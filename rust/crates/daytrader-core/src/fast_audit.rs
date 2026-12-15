//! Parallel single-pass Rust archive scanner and in-memory multi-variant F&O paper audit.
//!
//! Strictly paper-only (`live_execution_enabled = false`). Preserves bit-exact parity with
//! Python `prepare_archived_fno_day_streaming`, `fno_calibration.py`, `friction.py`, and
//! Rust `journal::PaperSession` while eliminating redundant Python `.jsonl.gz` passes and
//! multi-gigabyte disposable SQLite WAL churn on offline post-session audits.

use crate::cache::Position;
use crate::clock::{ist_ymd_hms_to_ns, ns_to_ist_parts, parse_hms, parse_ymd, NS_PER_SEC};
use crate::events::{KernelEvent, OptionChainSnapshotEvent, OptionStrikeQuote, TickEvent};
use crate::instruments::{Exchange, Instrument, InstrumentRegistry, OptionRight};
use crate::journal::{hash_bytes, MarketMode, SessionStrategySpec};
use crate::kernel::{ReplayReport, TradingKernel};
use crate::money::FixedPrice;
use crate::risk::Policy;
use crate::vrp::NiftyVrpIronCondorStrategy;
use flate2::read::MultiGzDecoder;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Cursor, Read};
use std::path::{Path, PathBuf};
use std::time::Instant;

const MAX_FIXED_PRICE_INR: f64 = 1e11;
const MIN_EXECUTABLE_LOT_QTY: i64 = 65;
const MIN_EXECUTABLE_LOT_QTY_SENSEX: i64 = 20;
const ENTRY_FIRST_MINUTE: u32 = 9 * 60 + 20;
const ENTRY_END_MINUTE: u32 = 15 * 60 + 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ReplayUnderlyingSpec {
    underlying: &'static str,
    opt_prefix: &'static str,
    spot_id: &'static str,
}

fn resolve_replay_underlying(raw: &str) -> Result<ReplayUnderlyingSpec, String> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "" | "NIFTY" => Ok(ReplayUnderlyingSpec {
            underlying: "NIFTY",
            opt_prefix: "NFO:OPT:NIFTY:",
            spot_id: "NSE:IDX:NIFTY50",
        }),
        "SENSEX" => Ok(ReplayUnderlyingSpec {
            underlying: "SENSEX",
            opt_prefix: "BFO:OPT:SENSEX:",
            spot_id: "BSE:IDX:SENSEX",
        }),
        other => Err(format!(
            "Unsupported audit underlying '{other}' (expected NIFTY or SENSEX)"
        )),
    }
}

fn default_underlying_nifty() -> String {
    "NIFTY".to_string()
}

fn is_finalized_jsonl(name: &str) -> bool {
    name.ends_with(".jsonl") || name.ends_with(".jsonl.gz")
}

#[inline]
fn fixed_price_scaled(inr: f64) -> FixedPrice {
    FixedPrice((inr * 10_000.0).round_ties_even() as i64)
}

#[inline]
fn check_fixed_price_inr(num: f64, allow_zero: bool) -> Option<f64> {
    if !num.is_finite() {
        return None;
    }
    if allow_zero {
        if (0.0..=MAX_FIXED_PRICE_INR).contains(&num) {
            Some(num)
        } else {
            None
        }
    } else if num > 0.0 && num <= MAX_FIXED_PRICE_INR {
        Some(num)
    } else {
        None
    }
}

fn value_to_finite_f64(val: Option<&Value>) -> Option<f64> {
    match val? {
        Value::Null | Value::Bool(_) | Value::Array(_) | Value::Object(_) => None,
        Value::Number(n) => {
            let f = n.as_f64()?;
            if f.is_finite() {
                Some(f)
            } else {
                None
            }
        }
        Value::String(s) => {
            let f: f64 = s.trim().parse().ok()?;
            if f.is_finite() {
                Some(f)
            } else {
                None
            }
        }
    }
}

fn value_to_safe_fixed_price(
    val: Option<&Value>,
    allow_zero: bool,
    default: Option<f64>,
) -> Option<f64> {
    match val {
        None | Some(Value::Null) => default,
        Some(v) => {
            let num = value_to_finite_f64(Some(v))?;
            check_fixed_price_inr(num, allow_zero)
        }
    }
}

const I64_MIN_F64: f64 = -9223372036854775808.0; // -2^63 (exact in f64)
const I64_MAX_EXCL_F64: f64 = 9223372036854775808.0; // +2^63 (exact in f64)

fn value_to_safe_int(val: Option<&Value>, default: i64) -> Option<i64> {
    match val {
        None | Some(Value::Null) => Some(default),
        Some(Value::Bool(_)) | Some(Value::Array(_)) | Some(Value::Object(_)) => None,
        Some(Value::Number(n)) => {
            if let Some(i) = n.as_i64() {
                Some(i)
            } else if let Some(u) = n.as_u64() {
                i64::try_from(u).ok()
            } else {
                let f = n.as_f64()?;
                if f.is_finite() && (I64_MIN_F64..I64_MAX_EXCL_F64).contains(&f) {
                    Some(f.trunc() as i64)
                } else {
                    None
                }
            }
        }
        Some(Value::String(s)) => s.trim().parse::<i64>().ok(),
    }
}

/// Strict integer parser matching `fno_calibration._parse_int` / `friction._positive_int`:
/// rejects non-integral floats, booleans, out-of-range floats, and non-numeric values.
fn value_to_strict_int(val: Option<&Value>) -> Option<i64> {
    match val? {
        Value::Null | Value::Bool(_) | Value::Array(_) | Value::Object(_) => None,
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(i)
            } else if let Some(u) = n.as_u64() {
                i64::try_from(u).ok()
            } else {
                let f = n.as_f64()?;
                if f.is_finite()
                    && f.fract() == 0.0
                    && (I64_MIN_F64..I64_MAX_EXCL_F64).contains(&f)
                {
                    Some(f as i64)
                } else {
                    None
                }
            }
        }
        Value::String(s) => s.trim().parse::<i64>().ok(),
    }
}

fn value_to_required_safe_int(val: Option<&Value>) -> Option<i64> {
    match val {
        None | Some(Value::Null) => None,
        other => value_to_safe_int(other, 0),
    }
}

fn valid_identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.:".contains(&b))
}

fn parse_option_id<'a>(
    iid: &'a str,
    expected_exch: &str,
    expected_und: &str,
    expected_expiry: Option<&str>,
    expected_right: Option<&str>,
) -> Option<(&'a str, f64, &'a str)> {
    let mut parts = iid.split(':');
    let p0 = parts.next()?;
    let p1 = parts.next()?;
    let p2 = parts.next()?;
    let p3 = parts.next()?;
    let p4 = parts.next()?;
    let p5 = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    if p0 != expected_exch || p1 != "OPT" || p2 != expected_und {
        return None;
    }
    let expiry = p3.trim();
    if expiry.is_empty() {
        return None;
    }
    if let Some(exp) = expected_expiry {
        if expiry != exp {
            return None;
        }
    }
    let strike: f64 = p4.trim().parse().ok()?;
    if !strike.is_finite() || strike <= 0.0 {
        return None;
    }
    if p5 != "CE" && p5 != "PE" {
        return None;
    }
    if let Some(rt) = expected_right {
        if p5 != rt {
            return None;
        }
    }
    Some((expiry, strike, p5))
}

fn parse_nifty_option_id<'a>(
    iid: &'a str,
    expected_expiry: Option<&str>,
    expected_right: Option<&str>,
) -> Option<(&'a str, f64, &'a str)> {
    parse_option_id(iid, "NFO", "NIFTY", expected_expiry, expected_right)
}

fn parse_sensex_option_id<'a>(
    iid: &'a str,
    expected_expiry: Option<&str>,
    expected_right: Option<&str>,
) -> Option<(&'a str, f64, &'a str)> {
    parse_option_id(iid, "BFO", "SENSEX", expected_expiry, expected_right)
}

#[inline]
fn moneyness_bucket(strike: f64, spot: f64) -> &'static str {
    let diff = (strike - spot).abs();
    if diff <= 75.0 {
        "ATM_0_75"
    } else if diff <= 200.0 {
        "NEAR_OTM_100_200"
    } else if diff <= 400.0 {
        "WING_250_400"
    } else {
        "FAR_WING_450_PLUS"
    }
}

#[inline]
fn sensex_moneyness_bucket(strike: f64, spot: f64) -> &'static str {
    let diff = (strike - spot).abs();
    if diff <= 250.0 {
        "ATM_0_250"
    } else if diff <= 700.0 {
        "NEAR_OTM_300_700"
    } else if diff <= 1400.0 {
        "WING_800_1400"
    } else {
        "FAR_WING_1500_PLUS"
    }
}

#[inline]
fn in_regular_session_hms(h: u32, m: u32, s: u32) -> bool {
    let sod = h * 3600 + m * 60 + s;
    sod >= (9 * 3600 + 15 * 60) && sod <= (15 * 3600 + 30 * 60)
}

#[inline]
fn fmt_ymd(y: i32, m: u32, d: u32) -> String {
    format!("{y:04}-{m:02}-{d:02}")
}

#[inline]
fn fmt_hm(h: u32, m: u32) -> String {
    format!("{h:02}:{m:02}")
}

fn infer_option_instrument(canonical_id: &str) -> Option<Instrument> {
    let parts: Vec<&str> = canonical_id.split(':').collect();
    if parts.len() != 6 || parts[1] != "OPT" {
        return None;
    }
    let exch = match parts[0].to_uppercase().as_str() {
        "NFO" => Exchange::Nfo,
        "BFO" => Exchange::Bfo,
        "NSE" => Exchange::Nse,
        "BSE" => Exchange::Bse,
        _ => Exchange::Nfo,
    };
    let und = parts[2].to_uppercase();
    let expiry = parts[3].to_string();
    let strike: f64 = parts[4].parse().ok()?;
    if !strike.is_finite() {
        return None;
    }
    let right = match parts[5].to_uppercase().as_str() {
        "CE" => OptionRight::Ce,
        "PE" => OptionRight::Pe,
        _ => return None,
    };
    let (lot_size, freeze_qty) = match und.as_str() {
        "NIFTY" => (65, 1755),
        "SENSEX" => (20, 1000),
        "BANKNIFTY" => (30, 900),
        "FINNIFTY" => (60, 1800),
        _ => (65, 1755),
    };
    Some(Instrument {
        canonical_id: canonical_id.to_string(),
        exchange: exch,
        segment: crate::instruments::Segment::IndexOption,
        symbol: format!("{und}_{expiry}_{}_{}", strike as i64, parts[5].to_uppercase()),
        tick_size: fixed_price_scaled(0.05),
        lot_size,
        freeze_quantity: freeze_qty,
        isin: None,
        underlying: Some(und),
        expiry: Some(expiry),
        strike: Some(fixed_price_scaled(strike)),
        right: Some(right),
        is_weekly: true,
        is_asm_esm: false,
        lower_circuit: None,
        upper_circuit: None,
        upstox_key: None,
        zerodha_symbol: None,
    })
}

fn load_recorded_option_metadata(day_dir: &Path, opt_prefix: &str) -> BTreeMap<String, Instrument> {
    let meta_path = day_dir.join("instruments.json");
    let raw = match fs::read_to_string(&meta_path) {
        Ok(s) => s,
        Err(_) => return BTreeMap::new(),
    };
    let rows: Vec<Value> = match serde_json::from_str(&raw) {
        Ok(v) => v,
        Err(_) => return BTreeMap::new(),
    };
    let mut out = BTreeMap::new();
    for row in rows {
        let Some(obj) = row.as_object() else { continue };
        let cid = obj
            .get("canonical_id")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if !cid.starts_with(opt_prefix) {
            continue;
        }
        let inferred = infer_option_instrument(cid);
        let default_lot = inferred.as_ref().map(|i| i.lot_size).unwrap_or(65);
        let default_freeze = inferred.as_ref().map(|i| i.freeze_quantity).unwrap_or(1755);
        let raw_tick = obj
            .get("tick_size")
            .and_then(|v| value_to_finite_f64(Some(v)))
            .unwrap_or(0.05);
        let raw_tick = if raw_tick == 0.0 { 0.05 } else { raw_tick };
        let norm_tick = if raw_tick >= 1.0 {
            ((raw_tick / 100.0) * 10_000.0).round_ties_even() / 10_000.0
        } else {
            (raw_tick.max(0.01) * 10_000.0).round_ties_even() / 10_000.0
        };
        let lot_size_raw = obj
            .get("lot_size")
            .and_then(|v| value_to_safe_int(Some(v), default_lot))
            .unwrap_or(default_lot);
        let lot_size = if lot_size_raw > 0 {
            lot_size_raw
        } else {
            default_lot
        };
        let freeze_raw = obj
            .get("freeze_quantity")
            .and_then(|v| value_to_safe_int(Some(v), 0))
            .unwrap_or(0);
        let freeze_quantity = if freeze_raw > 0 {
            freeze_raw
        } else {
            default_freeze
        };
        let exch_str = obj
            .get("exchange")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(|s| s.to_uppercase())
            .unwrap_or_else(|| {
                if cid.starts_with("BFO:") {
                    "BFO".to_string()
                } else {
                    "NFO".to_string()
                }
            });
        let exchange = match exch_str.as_str() {
            "NFO" => Exchange::Nfo,
            "BFO" => Exchange::Bfo,
            "NSE" => Exchange::Nse,
            "BSE" => Exchange::Bse,
            _ => Exchange::Nfo,
        };
        let symbol = obj
            .get("symbol")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| inferred.as_ref().map(|i| i.symbol.clone()))
            .unwrap_or_else(|| cid.to_string());
        let underlying = obj
            .get("underlying")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(|s| s.to_uppercase())
            .or_else(|| inferred.as_ref().and_then(|i| i.underlying.clone()))
            .unwrap_or_else(|| "NIFTY".to_string());
        let expiry = obj
            .get("expiry")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| inferred.as_ref().and_then(|i| i.expiry.clone()))
            .unwrap_or_default();
        let strike_val = obj
            .get("strike")
            .and_then(|v| if v.is_null() { None } else { value_to_finite_f64(Some(v)) })
            .or_else(|| inferred.as_ref().and_then(|i| i.strike.map(|s| s.to_inr())))
            .unwrap_or(0.0);
        let right_str = obj
            .get("right")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(|s| s.to_uppercase())
            .unwrap_or_else(|| {
                inferred
                    .as_ref()
                    .and_then(|i| i.right)
                    .map(|r| match r {
                        OptionRight::Ce => "CE".to_string(),
                        OptionRight::Pe => "PE".to_string(),
                    })
                    .unwrap_or_else(|| "CE".to_string())
            });
        let right = match right_str.as_str() {
            "PE" => OptionRight::Pe,
            _ => OptionRight::Ce,
        };
        let is_weekly = obj
            .get("is_weekly")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        out.insert(
            cid.to_string(),
            Instrument {
                canonical_id: cid.to_string(),
                exchange,
                segment: crate::instruments::Segment::IndexOption,
                symbol,
                tick_size: fixed_price_scaled(norm_tick),
                lot_size,
                freeze_quantity,
                isin: None,
                underlying: Some(underlying),
                expiry: Some(expiry),
                strike: Some(fixed_price_scaled(strike_val)),
                right: Some(right),
                is_weekly,
                is_asm_esm: false,
                lower_circuit: None,
                upper_circuit: None,
                // Match Python `_load_recorded_option_metadata` exactly so `spec-fno-{date}.json`
                // provenance & canonical `spec_hash` are bit-identical with `durable_wal`.
                upstox_key: None,
                zerodha_symbol: None,
            },
        );
    }
    out
}

/// Fast typed struct for common tick lines (avoids `serde_json::Value` allocations).
#[derive(Deserialize)]
struct FastTickLine<'a> {
    event_type: &'a str,
    payload: FastTickPayload<'a>,
}

#[derive(Deserialize)]
struct FastTickPayload<'a> {
    ts_event_ns: i64,
    instrument_id: &'a str,
    #[serde(default)]
    ltp: Option<f64>,
    bid: f64,
    ask: f64,
    #[serde(default)]
    bid_qty: Option<i64>,
    #[serde(default)]
    ask_qty: Option<i64>,
    #[serde(default)]
    volume: Option<i64>,
    #[serde(default)]
    oi: Option<i64>,
    #[serde(default)]
    iv: Option<f64>,
    #[serde(default)]
    delta: Option<f64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FnoCalDayScan {
    pub chain_snapshots: u64,
    pub session_minutes: Vec<String>,
    pub session_quote_minutes: Vec<String>,
    pub last_snap: Option<(i64, f64)>,
    pub valid_option_ticks: u64,
    pub rejected_option_ticks: u64,
    /// bucket -> sample_key ("HH:MM:iid") -> (ts_ns, spread, half_bps, bid_qty, ask_qty)
    pub minute_quotes: BTreeMap<String, BTreeMap<String, (i64, f64, f64, i64, i64)>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FrictionDayScan {
    pub source_shard_sha256: BTreeMap<String, String>,
    pub unreadable_or_mispartitioned_shards: Vec<String>,
    /// instrument_id -> minute_of_day -> (ts_ns, half_spread_bps)
    pub observed: BTreeMap<String, BTreeMap<u32, (i64, f64)>>,
    pub rejected: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ArchiveDayScan {
    pub trade_date: String,
    pub fno: FnoCalDayScan,
    #[serde(default)]
    pub sensex_fno: Option<FnoCalDayScan>,
    pub friction: FrictionDayScan,
    pub nifty_close: Option<(i64, f64)>,
    #[serde(default)]
    pub sensex_close: Option<(i64, f64)>,
    #[serde(default)]
    pub india_vix_close: Option<(i64, f64)>,
    pub scan_sec: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QuoteCoverage {
    pub native_tick_shards: usize,
    pub legacy_tick_shards: usize,
    pub option_ticks_loaded: u64,
    pub executable_option_ticks: u64,
    pub spot_ticks_loaded: u64,
    pub missing_spot_ticks: bool,
    pub chain_snapshots_loaded: u64,
    pub used_recorded_instruments_meta: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FastAuditVariantReq {
    pub key: String,
    pub session_id: String,
    pub strategy: SessionStrategySpec,
    #[serde(default = "default_seed")]
    pub seed: u64,
}

fn default_seed() -> u64 {
    42
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FastFnoAuditRequest {
    pub archive_day_dir: String,
    pub trade_date: String,
    pub asof: String,
    pub engine_sha256: String,
    pub policy: Value,
    pub variants: Vec<FastAuditVariantReq>,
    #[serde(default = "default_true")]
    pub include_day_scan: bool,
    #[serde(default)]
    pub max_workers: Option<usize>,
    #[serde(default = "default_underlying_nifty")]
    pub underlying: String,
}

fn default_true() -> bool {
    true
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FastVariantResult {
    pub key: String,
    pub session_id: String,
    pub instruments_registered: usize,
    pub events_submitted: usize,
    pub verified_seq: u64,
    pub orders_total: usize,
    pub fills_total: usize,
    pub gross_pnl_inr: f64,
    pub slippage_drag_already_in_gross_inr: f64,
    pub fees_2026_inr: f64,
    pub net_pnl_inr: f64,
    pub open_positions: usize,
    pub remaining_exposure: Vec<RemainingExposure>,
    pub flat: bool,
    pub reconcile_clean: bool,
    pub journal_closed: bool,
    pub replay_sec: f64,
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RemainingExposure {
    pub instrument_id: String,
    pub net_qty: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FastFnoAuditResponse {
    pub trade_date: String,
    pub instruments: Vec<Instrument>,
    pub events_total: usize,
    pub quote_coverage: QuoteCoverage,
    pub prep_sec: f64,
    pub replay_wall_sec: f64,
    pub variants: Vec<FastVariantResult>,
    pub day_scan: Option<ArchiveDayScan>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChainedDayInput {
    pub archive_day_dir: String,
    pub trade_date: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FastFnoChainedAuditRequest {
    pub days: Vec<ChainedDayInput>,
    pub asof: String,
    pub engine_sha256: String,
    pub policy: Value,
    pub variants: Vec<FastAuditVariantReq>,
    #[serde(default)]
    pub max_workers: Option<usize>,
    #[serde(default = "default_underlying_nifty")]
    pub underlying: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FastChainedVariantResult {
    #[serde(flatten)]
    pub base: FastVariantResult,
    pub product_type: String,
    pub entry_date: String,
    pub exit_date: String,
    pub carried_overnight_positions: usize,
    pub carried_overnight_legs: Vec<RemainingExposure>,
    pub overnight_carry_verified: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FastFnoChainedAuditResponse {
    pub trade_dates: Vec<String>,
    pub entry_date: String,
    pub exit_date: String,
    pub instruments: Vec<Instrument>,
    pub events_total: usize,
    pub quote_coverage_by_day: BTreeMap<String, QuoteCoverage>,
    pub prep_sec: f64,
    pub replay_wall_sec: f64,
    pub variants: Vec<FastChainedVariantResult>,
}

enum FastEventKind {
    Timer,
    Tick(TickEvent),
    OptionChain(OptionChainSnapshotEvent),
    Stop,
}

struct FastEvent {
    observed_ns: i64,
    kind: FastEventKind,
}

struct RawReplayItem {
    ts_ns: i64,
    prio: u8, // 0=timer, 1=tick, 2=option_chain
    sort_id: String,
    file_ord: usize,
    line_ord: usize,
    // For ticks only:
    is_option: bool,
    is_exec: bool,
    dedupe: (u64, u64, u64, i64, i64, i64, i64),
    kind: FastEventKind,
}

struct TickFileTask {
    path: PathBuf,
    rel_name: String,
    cal_file_ord: usize,
    replay_file_ord: Option<usize>,
    is_friction_gz: bool,
}

struct TickChunkResult {
    replay_items: Vec<RawReplayItem>,
    discovered_opt_ids: HashSet<String>,
    // fno_cal stats (NIFTY)
    valid_option_ticks: u64,
    rejected_option_ticks: u64,
    session_quote_minutes: HashSet<String>,
    // bucket -> sample_key -> (ts_ns, file_ord, line_ord, spread, half_bps, bid_qty, ask_qty)
    minute_quotes: HashMap<&'static str, HashMap<String, (i64, usize, usize, f64, f64, i64, i64)>>,
    // fno_cal stats (SENSEX)
    sensex_valid_option_ticks: u64,
    sensex_rejected_option_ticks: u64,
    sensex_session_quote_minutes: HashSet<String>,
    sensex_minute_quotes:
        HashMap<&'static str, HashMap<String, (i64, usize, usize, f64, f64, i64, i64)>>,
    // friction stats
    source_shard_sha256: BTreeMap<String, String>,
    failed_shards: Vec<String>,
    // (iid, minute) -> (ts_ns, file_ord, line_ord, half_spread)
    friction_observed: HashMap<(String, u32), (i64, usize, usize, f64)>,
    friction_rejected: HashMap<&'static str, u64>,
    // spot & India VIX closes from ws_ticks-*
    nifty_tick_close: Option<(i64, f64)>,
    sensex_tick_close: Option<(i64, f64)>,
    india_vix_tick_close: Option<(i64, f64)>,
}

fn read_lines_from_bytes(bytes: &[u8], is_gz: bool) -> Result<String, String> {
    if is_gz {
        let mut dec = MultiGzDecoder::new(Cursor::new(bytes));
        let mut out = String::new();
        dec.read_to_string(&mut out)
            .map_err(|e| format!("gzip decode error: {e}"))?;
        Ok(out)
    } else {
        String::from_utf8(bytes.to_vec()).map_err(|e| format!("utf8 decode error: {e}"))
    }
}

fn open_text_reader(path: &Path) -> Result<Box<dyn BufRead>, String> {
    let f = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    if path.extension().and_then(|s| s.to_str()) == Some("gz") {
        Ok(Box::new(BufReader::with_capacity(64 * 1024, MultiGzDecoder::new(f))))
    } else {
        Ok(Box::new(BufReader::with_capacity(64 * 1024, f)))
    }
}

fn list_sorted_day_files(day_dir: &Path) -> Result<Vec<(String, PathBuf)>, String> {
    let mut entries: Vec<(String, PathBuf)> = Vec::new();
    let rd = fs::read_dir(day_dir).map_err(|e| format!("read_dir {}: {e}", day_dir.display()))?;
    for ent in rd {
        let ent = ent.map_err(|e| format!("read_dir entry: {e}"))?;
        let path = ent.path();
        if !path.is_file() {
            continue;
        }
        if let Some(name) = path.file_name().and_then(|s| s.to_str()) {
            entries.push((name.to_string(), path));
        }
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(entries)
}

struct ChainScanOutput {
    replay_items: Vec<RawReplayItem>,
    discovered_opt_ids: HashSet<String>,
    chain_snapshots_replay: u64,
    // fno_calibration (NIFTY)
    chain_snapshots_cal: u64,
    session_minutes: BTreeSet<String>,
    snaps: Vec<(i64, f64)>,
    // fno_calibration (SENSEX)
    sensex_chain_snapshots_cal: u64,
    sensex_session_minutes: BTreeSet<String>,
    sensex_snaps: Vec<(i64, f64)>,
    // spot close fallbacks from option chain
    nifty_chain_close: Option<(i64, f64)>,
    sensex_chain_close: Option<(i64, f64)>,
}

fn chain_shard_belongs_to_other_underlying(path: &Path, replay_spec: ReplayUnderlyingSpec) -> bool {
    let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
        return false;
    };
    let lower = name.to_ascii_lowercase();
    match replay_spec.underlying {
        "NIFTY" => lower.starts_with("sensex_option_chain"),
        "SENSEX" => lower.starts_with("nifty_option_chain"),
        _ => false,
    }
}

#[allow(clippy::too_many_arguments)]
fn scan_option_chains_parallel(
    chain_paths: &[PathBuf],
    day: &str,
    asof: &str,
    start_ns: i64,
    end_ns: i64,
    need_replay: bool,
    replay_spec: ReplayUnderlyingSpec,
    threads: usize,
) -> Result<ChainScanOutput, String> {
    if chain_paths.is_empty() {
        return Ok(ChainScanOutput {
            replay_items: Vec::new(),
            discovered_opt_ids: HashSet::new(),
            chain_snapshots_replay: 0,
            chain_snapshots_cal: 0,
            session_minutes: BTreeSet::new(),
            snaps: Vec::new(),
            sensex_chain_snapshots_cal: 0,
            sensex_session_minutes: BTreeSet::new(),
            sensex_snaps: Vec::new(),
            nifty_chain_close: None,
            sensex_chain_close: None,
        });
    }
    let n_threads = threads.max(1).min(chain_paths.len());
    let chunk_len = chain_paths.len().div_ceil(n_threads);

    let per_thread: Vec<Result<ChainScanOutput, String>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(n_threads);
        for chunk_idx in 0..n_threads {
            let lo = chunk_idx * chunk_len;
            if lo >= chain_paths.len() {
                break;
            }
            let hi = (lo + chunk_len).min(chain_paths.len());
            let slice = &chain_paths[lo..hi];
            handles.push(s.spawn(move || -> Result<ChainScanOutput, String> {
                let mut replay_items = Vec::new();
                let mut discovered_opt_ids = HashSet::new();
                let mut chain_snapshots_replay = 0u64;
                let mut chain_snapshots_cal = 0u64;
                let mut session_minutes = BTreeSet::new();
                let mut snaps: Vec<(i64, f64)> = Vec::new();
                let mut sensex_chain_snapshots_cal = 0u64;
                let mut sensex_session_minutes = BTreeSet::new();
                let mut sensex_snaps: Vec<(i64, f64)> = Vec::new();
                let mut nifty_chain_close: Option<(i64, f64)> = None;
                let mut sensex_chain_close: Option<(i64, f64)> = None;

                for (rel_idx, path) in slice.iter().enumerate() {
                    let file_ord = lo + rel_idx;
                    let fail_on_shard_error =
                        need_replay && !chain_shard_belongs_to_other_underlying(path, replay_spec);
                    let reader = match open_text_reader(path) {
                        Ok(r) => r,
                        Err(e) => {
                            if fail_on_shard_error {
                                return Err(format!(
                                    "Unreadable option-chain shard {}: {e}",
                                    path.display()
                                ));
                            }
                            continue;
                        }
                    };
                    let mut shard_close: Option<(i64, f64)> = None;
                    let mut shard_sensex_close: Option<(i64, f64)> = None;
                    let mut shard_ok_for_close = true;
                    for (line_ord, line_res) in reader.lines().enumerate() {
                        let line = match line_res {
                            Ok(l) => l,
                            Err(e) => {
                                if fail_on_shard_error {
                                    return Err(format!(
                                        "Corrupt/truncated option-chain shard {}: {e}",
                                        path.display()
                                    ));
                                }
                                shard_ok_for_close = false;
                                break;
                            }
                        };
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                            shard_ok_for_close = false;
                            continue;
                        };
                        let Some(obj) = val.as_object() else {
                            shard_ok_for_close = false;
                            continue;
                        };
                        if obj.get("event_type").and_then(|v| v.as_str())
                            != Some("OptionChainSnapshotEvent")
                        {
                            continue;
                        }
                        let Some(p) = obj.get("payload").and_then(|v| v.as_object()) else {
                            shard_ok_for_close = false;
                            continue;
                        };

                        // 1. Replay extraction (scoped strictly to replay_spec.underlying)
                        if need_replay {
                            let und_raw = p
                                .get("underlying")
                                .and_then(|v| v.as_str())
                                .unwrap_or("NIFTY");
                            if und_raw.trim().eq_ignore_ascii_case(replay_spec.underlying) {
                                let strikes_slice: Option<&[Value]> = match p.get("strikes") {
                                    None | Some(Value::Null) => Some(&[]),
                                    Some(Value::Array(arr)) => Some(arr.as_slice()),
                                    Some(_) => None,
                                };
                                if let (Some(ts), Some(spot_val), Some(strikes_raw)) = (
                                    value_to_required_safe_int(p.get("ts_event_ns")),
                                    value_to_safe_fixed_price(p.get("spot_price"), false, None),
                                    strikes_slice,
                                ) {
                                    if ts >= start_ns && ts < end_ns {
                                        let mut strikes_out = Vec::with_capacity(strikes_raw.len());
                                        for s_val in strikes_raw {
                                            let Some(so) = s_val.as_object() else { continue };
                                            let st_f = value_to_safe_fixed_price(
                                                so.get("strike"),
                                                false,
                                                None,
                                            );
                                            let c_ltp = value_to_safe_fixed_price(
                                                so.get("call_ltp"),
                                                true,
                                                Some(0.0),
                                            );
                                            let p_ltp = value_to_safe_fixed_price(
                                                so.get("put_ltp"),
                                                true,
                                                Some(0.0),
                                            );
                                            let (Some(st_f), Some(c_ltp), Some(p_ltp)) =
                                                (st_f, c_ltp, p_ltp)
                                            else {
                                                continue;
                                            };
                                            strikes_out.push(OptionStrikeQuote {
                                                strike: fixed_price_scaled(st_f),
                                                call_id: so
                                                    .get("call_id")
                                                    .and_then(|v| v.as_str())
                                                    .map(str::to_string),
                                                put_id: so
                                                    .get("put_id")
                                                    .and_then(|v| v.as_str())
                                                    .map(str::to_string),
                                                call_ltp: fixed_price_scaled(c_ltp),
                                                put_ltp: fixed_price_scaled(p_ltp),
                                                call_iv: value_to_finite_f64(so.get("call_iv"))
                                                    .unwrap_or(0.0),
                                                put_iv: value_to_finite_f64(so.get("put_iv"))
                                                    .unwrap_or(0.0),
                                                call_delta: value_to_finite_f64(
                                                    so.get("call_delta"),
                                                )
                                                .unwrap_or(0.0),
                                                put_delta: value_to_finite_f64(so.get("put_delta"))
                                                    .unwrap_or(0.0),
                                            });
                                        }
                                        for s_val in strikes_raw {
                                            if let Some(so) = s_val.as_object() {
                                                for k in ["call_id", "put_id"] {
                                                    if let Some(oid) =
                                                        so.get(k).and_then(|v| v.as_str())
                                                    {
                                                        if oid.starts_with(replay_spec.opt_prefix) {
                                                            discovered_opt_ids
                                                                .insert(oid.to_string());
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        chain_snapshots_replay += 1;
                                        let exp_s = p
                                            .get("expiry")
                                            .and_then(|v| v.as_str())
                                            .unwrap_or("")
                                            .to_string();
                                        let und_s = und_raw.to_string();
                                        replay_items.push(RawReplayItem {
                                            ts_ns: ts,
                                            prio: 2,
                                            sort_id: exp_s.clone(),
                                            file_ord,
                                            line_ord,
                                            is_option: false,
                                            is_exec: false,
                                            dedupe: (0, 0, 0, 0, 0, 0, 0),
                                            kind: FastEventKind::OptionChain(
                                                OptionChainSnapshotEvent {
                                                    ts_event_ns: ts,
                                                    underlying: und_s,
                                                    expiry: exp_s,
                                                    spot_price: fixed_price_scaled(spot_val),
                                                    strikes: strikes_out,
                                                },
                                            ),
                                        });
                                    }
                                }
                            }
                        }

                        // 2. fno_calibration extraction (exact match with fno_calibration.py for NIFTY & SENSEX)
                        let cal_und = p
                            .get("underlying")
                            .and_then(|v| v.as_str())
                            .map(|u| u.trim().to_ascii_uppercase());
                        let is_nifty_cal = cal_und.as_deref() == Some("NIFTY");
                        let is_sensex_cal = cal_und.as_deref() == Some("SENSEX");
                        let expiry_cal = p
                            .get("expiry")
                            .and_then(|v| v.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty());
                        let ts_strict = value_to_strict_int(p.get("ts_event_ns"));
                        if is_nifty_cal || is_sensex_cal {
                            if let Some(ts_ns) = ts_strict {
                                let (y, m, d, _wd, h, min, sec) = ns_to_ist_parts(ts_ns);
                                let row_date = fmt_ymd(y, m, d);
                                if row_date == day && in_regular_session_hms(h, min, sec) {
                                    if row_date.as_str() <= asof {
                                        // Track spot close fallback from option chain strictly <= asof
                                        if let Some(sp) = value_to_finite_f64(p.get("spot_price")) {
                                            if sp > 0.0 {
                                                if is_nifty_cal
                                                    && shard_close
                                                        .is_none_or(|(prev_t, _)| ts_ns >= prev_t)
                                                {
                                                    shard_close = Some((ts_ns, sp));
                                                } else if is_sensex_cal
                                                    && shard_sensex_close
                                                        .is_none_or(|(prev_t, _)| ts_ns >= prev_t)
                                                {
                                                    shard_sensex_close = Some((ts_ns, sp));
                                                }
                                            }
                                        }
                                        if let (Some(exp), Some(spot), Some(strikes)) = (
                                            expiry_cal,
                                            value_to_finite_f64(p.get("spot_price"))
                                                .filter(|&v| v > 0.0),
                                            p.get("strikes")
                                                .and_then(|v| v.as_array())
                                                .filter(|a| !a.is_empty()),
                                        ) {
                                            let mut snapshot_valid = true;
                                            let mut has_valid_option_id = false;
                                            for s_val in strikes {
                                                let Some(so) = s_val.as_object() else {
                                                    snapshot_valid = false;
                                                    break;
                                                };
                                                let Some(k_val) =
                                                    value_to_finite_f64(so.get("strike"))
                                                else {
                                                    snapshot_valid = false;
                                                    break;
                                                };
                                                if k_val <= 0.0 {
                                                    snapshot_valid = false;
                                                    break;
                                                }
                                                if let Some(c_v) = so.get("call_id") {
                                                    if !c_v.is_null() {
                                                        let parsed = c_v.as_str().and_then(|cid| {
                                                            if is_sensex_cal {
                                                                parse_sensex_option_id(
                                                                    cid,
                                                                    Some(exp),
                                                                    Some("CE"),
                                                                )
                                                            } else {
                                                                parse_nifty_option_id(
                                                                    cid,
                                                                    Some(exp),
                                                                    Some("CE"),
                                                                )
                                                            }
                                                        });
                                                        match parsed {
                                                            Some(_) => has_valid_option_id = true,
                                                            None => {
                                                                snapshot_valid = false;
                                                                break;
                                                            }
                                                        }
                                                    }
                                                }
                                                if let Some(p_v) = so.get("put_id") {
                                                    if !p_v.is_null() {
                                                        let parsed = p_v.as_str().and_then(|pid| {
                                                            if is_sensex_cal {
                                                                parse_sensex_option_id(
                                                                    pid,
                                                                    Some(exp),
                                                                    Some("PE"),
                                                                )
                                                            } else {
                                                                parse_nifty_option_id(
                                                                    pid,
                                                                    Some(exp),
                                                                    Some("PE"),
                                                                )
                                                            }
                                                        });
                                                        match parsed {
                                                            Some(_) => has_valid_option_id = true,
                                                            None => {
                                                                snapshot_valid = false;
                                                                break;
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                            if snapshot_valid && has_valid_option_id {
                                                if is_sensex_cal {
                                                    sensex_chain_snapshots_cal += 1;
                                                    sensex_session_minutes.insert(fmt_hm(h, min));
                                                    sensex_snaps.push((ts_ns, spot));
                                                } else {
                                                    chain_snapshots_cal += 1;
                                                    session_minutes.insert(fmt_hm(h, min));
                                                    snaps.push((ts_ns, spot));
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if shard_ok_for_close {
                        if let Some((t, c)) = shard_close {
                            if nifty_chain_close.is_none_or(|(pt, _)| t >= pt) {
                                nifty_chain_close = Some((t, c));
                            }
                        }
                        if let Some((t, c)) = shard_sensex_close {
                            if sensex_chain_close.is_none_or(|(pt, _)| t >= pt) {
                                sensex_chain_close = Some((t, c));
                            }
                        }
                    }
                }

                Ok(ChainScanOutput {
                    replay_items,
                    discovered_opt_ids,
                    chain_snapshots_replay,
                    chain_snapshots_cal,
                    session_minutes,
                    snaps,
                    sensex_chain_snapshots_cal,
                    sensex_session_minutes,
                    sensex_snaps,
                    nifty_chain_close,
                    sensex_chain_close,
                })
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    let mut out = ChainScanOutput {
        replay_items: Vec::new(),
        discovered_opt_ids: HashSet::new(),
        chain_snapshots_replay: 0,
        chain_snapshots_cal: 0,
        session_minutes: BTreeSet::new(),
        snaps: Vec::new(),
        sensex_chain_snapshots_cal: 0,
        sensex_session_minutes: BTreeSet::new(),
        sensex_snaps: Vec::new(),
        nifty_chain_close: None,
        sensex_chain_close: None,
    };
    for part_res in per_thread {
        let part = part_res?;
        out.replay_items.extend(part.replay_items);
        out.discovered_opt_ids.extend(part.discovered_opt_ids);
        out.chain_snapshots_replay += part.chain_snapshots_replay;
        out.chain_snapshots_cal += part.chain_snapshots_cal;
        out.session_minutes.extend(part.session_minutes);
        out.snaps.extend(part.snaps);
        out.sensex_chain_snapshots_cal += part.sensex_chain_snapshots_cal;
        out.sensex_session_minutes.extend(part.sensex_session_minutes);
        out.sensex_snaps.extend(part.sensex_snaps);
        if let Some((t, c)) = part.nifty_chain_close {
            if out.nifty_chain_close.is_none_or(|(pt, _)| t >= pt) {
                out.nifty_chain_close = Some((t, c));
            }
        }
        if let Some((t, c)) = part.sensex_chain_close {
            if out.sensex_chain_close.is_none_or(|(pt, _)| t >= pt) {
                out.sensex_chain_close = Some((t, c));
            }
        }
    }
    out.snaps.sort_by_key(|x| x.0);
    out.sensex_snaps.sort_by_key(|x| x.0);
    Ok(out)
}

#[inline]
fn bisect_right_snap(snaps: &[(i64, f64)], ts_ns: i64) -> Option<f64> {
    let idx = snaps.partition_point(|&(t, _)| t <= ts_ns);
    if idx == 0 {
        None
    } else {
        Some(snaps[idx - 1].1)
    }
}

#[allow(clippy::too_many_arguments)]
fn process_tick_fields_cal(
    iid: &str,
    ts_ns: i64,
    ltp_present_non_null: bool,
    ltp_val: Option<f64>,
    bid_val: Option<f64>,
    ask_val: Option<f64>,
    bid_qty_val: Option<i64>,
    ask_qty_val: Option<i64>,
    day: &str,
    asof: &str,
    nifty_snaps: &[(i64, f64)],
    sensex_snaps: &[(i64, f64)],
    file_ord: usize,
    line_ord: usize,
    res: &mut TickChunkResult,
) {
    let is_nifty = iid.starts_with("NFO:OPT:NIFTY:");
    let is_sensex = !is_nifty && iid.starts_with("BFO:OPT:SENSEX:");
    if !is_nifty && !is_sensex {
        return;
    }
    let (snaps, min_lot_qty, parsed) = if is_sensex {
        (
            sensex_snaps,
            MIN_EXECUTABLE_LOT_QTY_SENSEX,
            parse_sensex_option_id(iid, None, None),
        )
    } else {
        (
            nifty_snaps,
            MIN_EXECUTABLE_LOT_QTY,
            parse_nifty_option_id(iid, None, None),
        )
    };
    let (valid_cnt, rej_cnt, quote_mins, minute_quotes) = if is_sensex {
        (
            &mut res.sensex_valid_option_ticks,
            &mut res.sensex_rejected_option_ticks,
            &mut res.sensex_session_quote_minutes,
            &mut res.sensex_minute_quotes,
        )
    } else {
        (
            &mut res.valid_option_ticks,
            &mut res.rejected_option_ticks,
            &mut res.session_quote_minutes,
            &mut res.minute_quotes,
        )
    };

    let Some((_exp, strike, _rt)) = parsed else {
        *rej_cnt += 1;
        return;
    };
    let (y, m, d, _wd, h, min, sec) = ns_to_ist_parts(ts_ns);
    let row_date = fmt_ymd(y, m, d);
    if row_date != day || row_date.as_str() > asof || !in_regular_session_hms(h, min, sec) {
        *rej_cnt += 1;
        return;
    }
    if ltp_present_non_null && ltp_val.is_none_or(|v| !v.is_finite() || v <= 0.0) {
        *rej_cnt += 1;
        return;
    }
    let (Some(bid), Some(ask), Some(bq), Some(aq)) = (bid_val, ask_val, bid_qty_val, ask_qty_val)
    else {
        *rej_cnt += 1;
        return;
    };
    if !bid.is_finite()
        || !ask.is_finite()
        || bid <= 0.0
        || ask <= 0.0
        || bid >= ask
        || bq < min_lot_qty
        || aq < min_lot_qty
    {
        *rej_cnt += 1;
        return;
    }
    let Some(spot) = bisect_right_snap(snaps, ts_ns) else {
        *rej_cnt += 1;
        return;
    };
    if !spot.is_finite() || spot <= 0.0 {
        *rej_cnt += 1;
        return;
    }
    let mid = 0.5 * (bid + ask);
    let spread = ask - bid;
    let half_bps = if mid > 0.0 {
        (0.5 * spread / mid) * 10_000.0
    } else {
        f64::NAN
    };
    if !(mid.is_finite() && spread.is_finite() && half_bps.is_finite()) {
        *rej_cnt += 1;
        return;
    }
    *valid_cnt += 1;
    let minute_key = fmt_hm(h, min);
    if !quote_mins.contains(&minute_key) {
        quote_mins.insert(minute_key.clone());
    }
    let bucket = if is_sensex {
        sensex_moneyness_bucket(strike, spot)
    } else {
        moneyness_bucket(strike, spot)
    };
    let sample_key = format!("{minute_key}:{iid}");
    let entry = minute_quotes
        .entry(bucket)
        .or_default()
        .entry(sample_key);
    match entry {
        std::collections::hash_map::Entry::Vacant(v) => {
            v.insert((ts_ns, file_ord, line_ord, spread, half_bps, bq, aq));
        }
        std::collections::hash_map::Entry::Occupied(mut o) => {
            let prev = o.get();
            // Match sequential `ts_ns >= prev.0` across sorted (file_ord, line_ord)
            if ts_ns > prev.0 || (ts_ns == prev.0 && (file_ord, line_ord) >= (prev.1, prev.2)) {
                o.insert((ts_ns, file_ord, line_ord, spread, half_bps, bq, aq));
            }
        }
    }
}

struct FrictionShardBuf {
    observed: HashMap<(String, u32), (i64, usize, usize, f64)>,
    rejected: HashMap<&'static str, u64>,
}

impl FrictionShardBuf {
    fn new() -> Self {
        Self {
            observed: HashMap::new(),
            rejected: HashMap::new(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push_tick(
        &mut self,
        iid: Option<&str>,
        ts_ns: i64,
        ltp_present_non_null: bool,
        ltp_val: Option<f64>,
        bid_val: Option<f64>,
        ask_val: Option<f64>,
        bid_qty_val: Option<i64>,
        ask_qty_val: Option<i64>,
        asof: &str,
        file_ord: usize,
        line_ord: usize,
    ) {
        let Some(iid) = iid else {
            *self.rejected.entry("malformed_tick").or_insert(0) += 1;
            return;
        };
        if !iid.starts_with("NSE:EQ:") {
            *self.rejected.entry("non_equity").or_insert(0) += 1;
            return;
        }
        let (y, m, d, wd, h, min, sec) = ns_to_ist_parts(ts_ns);
        let minute = h * 60 + min;
        let row_date = fmt_ymd(y, m, d);
        if wd >= 5
            || row_date.as_str() > asof
            || !(ENTRY_FIRST_MINUTE..ENTRY_END_MINUTE).contains(&minute)
        {
            *self
                .rejected
                .entry("outside_completed_entry_session")
                .or_insert(0) += 1;
            return;
        }
        if sec < 50 {
            *self.rejected.entry("not_near_minute_close").or_insert(0) += 1;
            return;
        }
        // Check bid/ask before ltp to match friction.py check order exactly.
        let bid = bid_val.filter(|v| v.is_finite());
        let ask = ask_val.filter(|v| v.is_finite());
        if ltp_present_non_null && ltp_val.is_none_or(|v| !v.is_finite() || v <= 0.0) {
            *self
                .rejected
                .entry("invalid_locked_or_empty_depth")
                .or_insert(0) += 1;
            return;
        }
        let (Some(bid), Some(ask), Some(bq), Some(aq)) = (bid, ask, bid_qty_val, ask_qty_val)
        else {
            *self
                .rejected
                .entry("invalid_locked_or_empty_depth")
                .or_insert(0) += 1;
            return;
        };
        if !(bid > 0.0 && bid < ask && bq > 0 && aq > 0) {
            *self
                .rejected
                .entry("invalid_locked_or_empty_depth")
                .or_insert(0) += 1;
            return;
        }
        let half_spread = (ask - bid) / (ask + bid) * 10_000.0;
        if !half_spread.is_finite() {
            *self
                .rejected
                .entry("invalid_locked_or_empty_depth")
                .or_insert(0) += 1;
            return;
        }
        let key = (iid.to_string(), minute);
        match self.observed.entry(key) {
            std::collections::hash_map::Entry::Vacant(v) => {
                v.insert((ts_ns, file_ord, line_ord, half_spread));
            }
            std::collections::hash_map::Entry::Occupied(mut o) => {
                let prev = o.get();
                // Python friction.py: `if key not in observed or timestamp > observed[key][0]:`
                // Strict `>` means on equal ts_ns, earlier (file_ord, line_ord) wins.
                if ts_ns > prev.0 {
                    o.insert((ts_ns, file_ord, line_ord, half_spread));
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn scan_ticks_parallel(
    tasks: &[TickFileTask],
    day: &str,
    asof: &str,
    start_ns: i64,
    end_ns: i64,
    snaps: &[(i64, f64)],
    sensex_snaps: &[(i64, f64)],
    need_replay: bool,
    replay_spec: ReplayUnderlyingSpec,
    need_scan: bool,
    threads: usize,
) -> Result<TickChunkResult, String> {
    if tasks.is_empty() {
        return Ok(TickChunkResult {
            replay_items: Vec::new(),
            discovered_opt_ids: HashSet::new(),
            valid_option_ticks: 0,
            rejected_option_ticks: 0,
            session_quote_minutes: HashSet::new(),
            minute_quotes: HashMap::new(),
            sensex_valid_option_ticks: 0,
            sensex_rejected_option_ticks: 0,
            sensex_session_quote_minutes: HashSet::new(),
            sensex_minute_quotes: HashMap::new(),
            source_shard_sha256: BTreeMap::new(),
            failed_shards: Vec::new(),
            friction_observed: HashMap::new(),
            friction_rejected: HashMap::new(),
            nifty_tick_close: None,
            sensex_tick_close: None,
            india_vix_tick_close: None,
        });
    }
    let n_threads = threads.max(1).min(tasks.len());
    let chunk_len = tasks.len().div_ceil(n_threads);

    let per_thread: Vec<Result<TickChunkResult, String>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(n_threads);
        for chunk_idx in 0..n_threads {
            let lo = chunk_idx * chunk_len;
            if lo >= tasks.len() {
                break;
            }
            let hi = (lo + chunk_len).min(tasks.len());
            let slice = &tasks[lo..hi];
            handles.push(s.spawn(move || -> Result<TickChunkResult, String> {
                let mut res = TickChunkResult {
                    replay_items: Vec::new(),
                    discovered_opt_ids: HashSet::new(),
                    valid_option_ticks: 0,
                    rejected_option_ticks: 0,
                    session_quote_minutes: HashSet::new(),
                    minute_quotes: HashMap::new(),
                    sensex_valid_option_ticks: 0,
                    sensex_rejected_option_ticks: 0,
                    sensex_session_quote_minutes: HashSet::new(),
                    sensex_minute_quotes: HashMap::new(),
                    source_shard_sha256: BTreeMap::new(),
                    failed_shards: Vec::new(),
                    friction_observed: HashMap::new(),
                    friction_rejected: HashMap::new(),
                    nifty_tick_close: None,
                    sensex_tick_close: None,
                    india_vix_tick_close: None,
                };

                for task in slice {
                    let is_gz = task.path.extension().and_then(|e| e.to_str()) == Some("gz");
                    let do_friction = need_scan && task.is_friction_gz && day <= asof;
                    let do_cal = need_scan && day <= asof;
                    let do_replay = need_replay && task.replay_file_ord.is_some();
                    let is_ws_ticks = task
                        .path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with("ws_ticks-"));

                    if !do_friction && !do_cal && !do_replay {
                        continue;
                    }

                    let raw_bytes = match fs::read(&task.path) {
                        Ok(b) => b,
                        Err(e) => {
                            if do_replay {
                                return Err(format!(
                                    "Unreadable tick shard {}: {e}",
                                    task.path.display()
                                ));
                            }
                            if do_cal {
                                res.rejected_option_ticks += 1;
                                res.sensex_rejected_option_ticks += 1;
                            }
                            if do_friction {
                                res.failed_shards.push(task.rel_name.clone());
                            }
                            continue;
                        }
                    };

                    let pre_sha = if do_friction {
                        let h = hash_bytes(&raw_bytes);
                        res.source_shard_sha256.insert(task.rel_name.clone(), h.clone());
                        Some(h)
                    } else {
                        None
                    };

                    let text = match read_lines_from_bytes(&raw_bytes, is_gz) {
                        Ok(t) => t,
                        Err(e) => {
                            if do_replay {
                                return Err(format!(
                                    "Corrupt/truncated tick shard {}: {e}",
                                    task.path.display()
                                ));
                            }
                            if do_cal {
                                res.rejected_option_ticks += 1;
                                res.sensex_rejected_option_ticks += 1;
                            }
                            if do_friction {
                                res.failed_shards.push(task.rel_name.clone());
                                // Preserve friction.py post-read TOCTOU hash check even for corrupt shards
                                if let Some(expected_sha) = pre_sha {
                                    let post_bytes = fs::read(&task.path).map_err(|_| {
                                        "Archive changed during spread measurement".to_string()
                                    })?;
                                    if hash_bytes(&post_bytes) != expected_sha {
                                        return Err("Archive changed during spread measurement".into());
                                    }
                                }
                            }
                            continue;
                        }
                    };

                    let mut fric_buf = if do_friction {
                        Some(FrictionShardBuf::new())
                    } else {
                        None
                    };
                    let mut fric_failed = false;
                    let mut shard_nifty_close: Option<(i64, f64)> = None;
                    let mut shard_sensex_close: Option<(i64, f64)> = None;
                    let mut shard_vix_close: Option<(i64, f64)> = None;
                    let mut shard_ok_for_nifty_close = true;

                    for (line_ord, raw_line) in text.lines().enumerate() {
                        let trimmed = raw_line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }

                        // Fast zero-Value path for well-formed TickEvent lines
                        if let Ok(fast) = serde_json::from_str::<FastTickLine>(trimmed) {
                            if fast.event_type != "TickEvent" {
                                continue;
                            }
                            let p = &fast.payload;
                            let ts = p.ts_event_ns;
                            let iid = p.instrument_id;

                            // 1. Replay path (scoped strictly to replay_spec)
                            if do_replay {
                                let is_spot = iid == replay_spec.spot_id;
                                let is_vix = iid == "NSE:IDX:INDIAVIX";
                                let is_opt = iid.starts_with(replay_spec.opt_prefix);
                                if (is_opt || is_spot || is_vix) && ts >= start_ns && ts < end_ns {
                                    if let (Some(ltp_f), Some(bid_f), Some(ask_f)) = (
                                        p.ltp.and_then(|v| check_fixed_price_inr(v, false)),
                                        check_fixed_price_inr(p.bid, true),
                                        check_fixed_price_inr(p.ask, true),
                                    ) {
                                        let bid_q = p.bid_qty.unwrap_or(0);
                                        let ask_q = p.ask_qty.unwrap_or(0);
                                        let vol_i = p.volume.unwrap_or(0);
                                        let oi_i = p.oi.unwrap_or(0);
                                        if is_opt && !res.discovered_opt_ids.contains(iid) {
                                            res.discovered_opt_ids.insert(iid.to_string());
                                        }
                                        let ltp_n = ltp_f + 0.0;
                                        let bid_n = bid_f + 0.0;
                                        let ask_n = ask_f + 0.0;
                                        let is_exec = is_opt
                                            && bid_f > 0.0
                                            && ask_f > 0.0
                                            && bid_f < ask_f
                                            && bid_q > 0
                                            && ask_q > 0;
                                        res.replay_items.push(RawReplayItem {
                                            ts_ns: ts,
                                            prio: 1,
                                            sort_id: iid.to_string(),
                                            file_ord: task.replay_file_ord.unwrap(),
                                            line_ord,
                                            is_option: is_opt,
                                            is_exec,
                                            dedupe: (
                                                ltp_n.to_bits(),
                                                bid_n.to_bits(),
                                                ask_n.to_bits(),
                                                bid_q,
                                                ask_q,
                                                vol_i,
                                                oi_i,
                                            ),
                                            kind: FastEventKind::Tick(TickEvent {
                                                ts_event_ns: ts,
                                                instrument_id: iid.to_string(),
                                                ltp: fixed_price_scaled(ltp_f),
                                                bid: fixed_price_scaled(bid_f),
                                                ask: fixed_price_scaled(ask_f),
                                                bid_qty: bid_q,
                                                ask_qty: ask_q,
                                                volume: vol_i,
                                                oi: oi_i,
                                                iv: p.iv.filter(|v| v.is_finite()),
                                                delta: p.delta.filter(|v| v.is_finite()),
                                            }),
                                        });
                                    }
                                }
                            }

                            // 2. NIFTY spot, SENSEX spot & India VIX close from ws_ticks-*
                            if day <= asof
                                && is_ws_ticks
                                && (iid == "NSE:IDX:NIFTY50"
                                    || iid == "BSE:IDX:SENSEX"
                                    || iid == "NSE:IDX:INDIAVIX")
                            {
                                let (y, m, d, _wd, h, min, sec) = ns_to_ist_parts(ts);
                                if fmt_ymd(y, m, d) == day && in_regular_session_hms(h, min, sec) {
                                    if let Some(c) = p.ltp.filter(|v| v.is_finite() && *v > 0.0) {
                                        if iid == "NSE:IDX:NIFTY50" {
                                            if shard_nifty_close.is_none_or(|(pt, _)| ts >= pt) {
                                                shard_nifty_close = Some((ts, c));
                                            }
                                        } else if iid == "BSE:IDX:SENSEX" {
                                            if shard_sensex_close.is_none_or(|(pt, _)| ts >= pt) {
                                                shard_sensex_close = Some((ts, c));
                                            }
                                        } else if shard_vix_close.is_none_or(|(pt, _)| ts >= pt) {
                                            shard_vix_close = Some((ts, c));
                                        }
                                    }
                                }
                            }

                            // 3. fno_calibration path (both NIFTY & SENSEX in one pass)
                            if do_cal {
                                process_tick_fields_cal(
                                    iid,
                                    ts,
                                    p.ltp.is_some(),
                                    p.ltp,
                                    Some(p.bid),
                                    Some(p.ask),
                                    p.bid_qty,
                                    p.ask_qty,
                                    day,
                                    asof,
                                    snaps,
                                    sensex_snaps,
                                    task.cal_file_ord,
                                    line_ord,
                                    &mut res,
                                );
                            }

                            // 4. friction path
                            if do_friction && !fric_failed {
                                let (y, m, d, _wd, _h, _min, _sec) = ns_to_ist_parts(ts);
                                let row_date = fmt_ymd(y, m, d);
                                if row_date != day || row_date.as_str() > asof {
                                    fric_failed = true;
                                } else if let Some(ref mut fb) = fric_buf {
                                    fb.push_tick(
                                        Some(iid),
                                        ts,
                                        p.ltp.is_some(),
                                        p.ltp,
                                        Some(p.bid),
                                        Some(p.ask),
                                        p.bid_qty,
                                        p.ask_qty,
                                        asof,
                                        task.cal_file_ord,
                                        line_ord,
                                    );
                                }
                            }
                            continue;
                        }

                        // Fallback Value path for unusual / malformed / non-TickEvent rows
                        let val = match serde_json::from_str::<Value>(trimmed) {
                            Ok(v) => v,
                            Err(_) => {
                                shard_ok_for_nifty_close = false;
                                if do_cal {
                                    res.rejected_option_ticks += 1;
                                    res.sensex_rejected_option_ticks += 1;
                                }
                                if do_friction {
                                    fric_failed = true;
                                }
                                continue;
                            }
                        };
                        let Some(obj) = val.as_object() else {
                            shard_ok_for_nifty_close = false;
                            if do_cal {
                                res.rejected_option_ticks += 1;
                                res.sensex_rejected_option_ticks += 1;
                            }
                            if do_friction {
                                fric_failed = true;
                            }
                            continue;
                        };
                        let ev_type = obj.get("event_type").and_then(|v| v.as_str());
                        if ev_type != Some("TickEvent") {
                            continue;
                        }
                        let Some(p) = obj.get("payload").and_then(|v| v.as_object()) else {
                            shard_ok_for_nifty_close = false;
                            if do_cal {
                                res.rejected_option_ticks += 1;
                                res.sensex_rejected_option_ticks += 1;
                            }
                            if do_friction {
                                fric_failed = true;
                            }
                            continue;
                        };

                        // 1. Replay fallback
                        if do_replay {
                            let iid_opt = p.get("instrument_id");
                            let iid = match iid_opt {
                                Some(Value::String(s)) => s.clone(),
                                Some(Value::Null) | None => String::new(),
                                Some(other) => other.to_string(),
                            };
                            let is_spot = iid == replay_spec.spot_id;
                            let is_vix = iid == "NSE:IDX:INDIAVIX";
                            let is_opt = iid.starts_with(replay_spec.opt_prefix);
                            if is_opt || is_spot || is_vix {
                                if let (
                                    Some(ts),
                                    Some(ltp_f),
                                    Some(bid_f),
                                    Some(ask_f),
                                    Some(bid_q),
                                    Some(ask_q),
                                    Some(vol_i),
                                    Some(oi_i),
                                ) = (
                                    p.get("ts_event_ns")
                                        .and_then(|v| value_to_safe_int(Some(v), 0)),
                                    value_to_safe_fixed_price(p.get("ltp"), false, None),
                                    value_to_safe_fixed_price(p.get("bid"), true, Some(0.0)),
                                    value_to_safe_fixed_price(p.get("ask"), true, Some(0.0)),
                                    value_to_safe_int(p.get("bid_qty"), 0),
                                    value_to_safe_int(p.get("ask_qty"), 0),
                                    value_to_safe_int(p.get("volume"), 0),
                                    value_to_safe_int(p.get("oi"), 0),
                                ) {
                                    if ts >= start_ns && ts < end_ns {
                                        if is_opt && !res.discovered_opt_ids.contains(&iid) {
                                            res.discovered_opt_ids.insert(iid.clone());
                                        }
                                        let ltp_n = ltp_f + 0.0;
                                        let bid_n = bid_f + 0.0;
                                        let ask_n = ask_f + 0.0;
                                        let is_exec = is_opt
                                            && bid_f > 0.0
                                            && ask_f > 0.0
                                            && bid_f < ask_f
                                            && bid_q > 0
                                            && ask_q > 0;
                                        res.replay_items.push(RawReplayItem {
                                            ts_ns: ts,
                                            prio: 1,
                                            sort_id: iid.clone(),
                                            file_ord: task.replay_file_ord.unwrap(),
                                            line_ord,
                                            is_option: is_opt,
                                            is_exec,
                                            dedupe: (
                                                ltp_n.to_bits(),
                                                bid_n.to_bits(),
                                                ask_n.to_bits(),
                                                bid_q,
                                                ask_q,
                                                vol_i,
                                                oi_i,
                                            ),
                                            kind: FastEventKind::Tick(TickEvent {
                                                ts_event_ns: ts,
                                                instrument_id: iid,
                                                ltp: fixed_price_scaled(ltp_f),
                                                bid: fixed_price_scaled(bid_f),
                                                ask: fixed_price_scaled(ask_f),
                                                bid_qty: bid_q,
                                                ask_qty: ask_q,
                                                volume: vol_i,
                                                oi: oi_i,
                                                iv: value_to_finite_f64(p.get("iv")),
                                                delta: value_to_finite_f64(p.get("delta")),
                                            }),
                                        });
                                    }
                                }
                            }
                        }

                        // 2. NIFTY spot, SENSEX spot & India VIX close fallback
                        if day <= asof && is_ws_ticks {
                            let iid_s = p.get("instrument_id").and_then(|v| v.as_str());
                            if iid_s == Some("NSE:IDX:NIFTY50")
                                || iid_s == Some("BSE:IDX:SENSEX")
                                || iid_s == Some("NSE:IDX:INDIAVIX")
                            {
                                if let Some(ts) = value_to_required_safe_int(p.get("ts_event_ns")) {
                                    let (y, m, d, _wd, h, min, sec) = ns_to_ist_parts(ts);
                                    if fmt_ymd(y, m, d) == day
                                        && in_regular_session_hms(h, min, sec)
                                    {
                                        if let Some(c) =
                                            value_to_finite_f64(p.get("ltp")).filter(|v| *v > 0.0)
                                        {
                                            if iid_s == Some("NSE:IDX:NIFTY50") {
                                                if shard_nifty_close.is_none_or(|(pt, _)| ts >= pt)
                                                {
                                                    shard_nifty_close = Some((ts, c));
                                                }
                                            } else if iid_s == Some("BSE:IDX:SENSEX") {
                                                if shard_sensex_close
                                                    .is_none_or(|(pt, _)| ts >= pt)
                                                {
                                                    shard_sensex_close = Some((ts, c));
                                                }
                                            } else if shard_vix_close.is_none_or(|(pt, _)| ts >= pt)
                                            {
                                                shard_vix_close = Some((ts, c));
                                            }
                                        }
                                    }
                                } else {
                                    shard_ok_for_nifty_close = false;
                                }
                            }
                        }

                        // 3. fno_calibration fallback (both NIFTY & SENSEX)
                        if do_cal {
                            match p.get("instrument_id").and_then(|v| v.as_str()) {
                                None => {
                                    res.rejected_option_ticks += 1;
                                    res.sensex_rejected_option_ticks += 1;
                                }
                                Some(iid)
                                    if !iid.starts_with("NFO:OPT:NIFTY:")
                                        && !iid.starts_with("BFO:OPT:SENSEX:") => {}
                                Some(iid) => match value_to_strict_int(p.get("ts_event_ns")) {
                                    None => {
                                        if iid.starts_with("BFO:OPT:SENSEX:") {
                                            res.sensex_rejected_option_ticks += 1;
                                        } else {
                                            res.rejected_option_ticks += 1;
                                        }
                                    }
                                    Some(ts) => {
                                        let ltp_non_null =
                                            p.get("ltp").is_some_and(|v| !v.is_null());
                                        process_tick_fields_cal(
                                            iid,
                                            ts,
                                            ltp_non_null,
                                            value_to_finite_f64(p.get("ltp")),
                                            value_to_finite_f64(p.get("bid")),
                                            value_to_finite_f64(p.get("ask")),
                                            value_to_strict_int(p.get("bid_qty")),
                                            value_to_strict_int(p.get("ask_qty")),
                                            day,
                                            asof,
                                            snaps,
                                            sensex_snaps,
                                            task.cal_file_ord,
                                            line_ord,
                                            &mut res,
                                        );
                                    }
                                },
                            }
                        }

                        // 4. friction fallback
                        if do_friction && !fric_failed {
                            let ts_raw = p.get("ts_event_ns");
                            let ts_parsed = match ts_raw {
                                None | Some(Value::Null) | Some(Value::Bool(_)) => None,
                                Some(v) => value_to_safe_int(Some(v), 0),
                            };
                            let Some(ts) = ts_parsed else {
                                fric_failed = true;
                                continue;
                            };
                            let (y, m, d, _wd, _h, _min, _sec) = ns_to_ist_parts(ts);
                            let row_date = fmt_ymd(y, m, d);
                            if row_date != day || row_date.as_str() > asof {
                                fric_failed = true;
                                continue;
                            }
                            if let Some(ref mut fb) = fric_buf {
                                // Match friction.py exact KeyError/ValueError -> malformed_tick vs None/bool -> invalid_locked_or_empty_depth
                                let parse_fric_float = |v: Option<&Value>| -> Result<Option<f64>, ()> {
                                    match v {
                                        None => Err(()), // KeyError -> malformed_tick
                                        Some(Value::Null) | Some(Value::Bool(_)) => Ok(None),
                                        Some(Value::Number(n)) => {
                                            let f = n.as_f64().ok_or(())?;
                                            Ok(if f.is_finite() { Some(f) } else { None })
                                        }
                                        Some(Value::String(s)) => {
                                            let f: f64 = s.trim().parse().map_err(|_| ())?;
                                            Ok(if f.is_finite() { Some(f) } else { None })
                                        }
                                        Some(_) => Err(()), // TypeError -> malformed_tick
                                    }
                                };
                                let parse_fric_pos_int = |v: Option<&Value>| -> Result<Option<i64>, ()> {
                                    match v {
                                        None => Ok(None), // default 0 -> <= 0 -> None
                                        Some(Value::Null) | Some(Value::Bool(_)) => Ok(None),
                                        Some(Value::Number(n)) => {
                                            if let Some(i) = n.as_i64() {
                                                Ok(if i > 0 { Some(i) } else { None })
                                            } else if let Some(u) = n.as_u64() {
                                                let i = i64::try_from(u).map_err(|_| ())?;
                                                Ok(if i > 0 { Some(i) } else { None })
                                            } else {
                                                let f = n.as_f64().ok_or(())?;
                                                if !f.is_finite() || f.fract() != 0.0 {
                                                    Ok(None)
                                                } else if (I64_MIN_F64..I64_MAX_EXCL_F64).contains(&f) {
                                                    let i = f as i64;
                                                    Ok(if i > 0 { Some(i) } else { None })
                                                } else {
                                                    Err(())
                                                }
                                            }
                                        }
                                        Some(Value::String(s)) => {
                                            let i: i64 = s.trim().parse().map_err(|_| ())?;
                                            Ok(if i > 0 { Some(i) } else { None })
                                        }
                                        Some(_) => Err(()),
                                    }
                                };
                                let iid_opt = p.get("instrument_id").and_then(|v| v.as_str());
                                if iid_opt.is_none() {
                                    *fb.rejected.entry("malformed_tick").or_insert(0) += 1;
                                } else if !iid_opt.unwrap().starts_with("NSE:EQ:") {
                                    *fb.rejected.entry("non_equity").or_insert(0) += 1;
                                } else {
                                    let (y, m, d, wd, h, min, sec) = ns_to_ist_parts(ts);
                                    let minute = h * 60 + min;
                                    let row_date = fmt_ymd(y, m, d);
                                    if wd >= 5
                                        || row_date.as_str() > asof
                                        || !(ENTRY_FIRST_MINUTE..ENTRY_END_MINUTE).contains(&minute)
                                    {
                                        *fb.rejected
                                            .entry("outside_completed_entry_session")
                                            .or_insert(0) += 1;
                                    } else if sec < 50 {
                                        *fb.rejected
                                            .entry("not_near_minute_close")
                                            .or_insert(0) += 1;
                                    } else {
                                        let bid_res = parse_fric_float(p.get("bid"));
                                        let ask_res = parse_fric_float(p.get("ask"));
                                        let ltp_non_null =
                                            p.get("ltp").is_some_and(|v| !v.is_null());
                                        let ltp_res = if ltp_non_null {
                                            parse_fric_float(p.get("ltp"))
                                        } else {
                                            Ok(None)
                                        };
                                        let bq_res = parse_fric_pos_int(p.get("bid_qty"));
                                        let aq_res = parse_fric_pos_int(p.get("ask_qty"));
                                        match (bid_res, ask_res, ltp_res, bq_res, aq_res) {
                                            (Ok(b), Ok(a), Ok(l), Ok(bq), Ok(aq)) => {
                                                fb.push_tick(
                                                    iid_opt,
                                                    ts,
                                                    ltp_non_null,
                                                    l,
                                                    b,
                                                    a,
                                                    bq,
                                                    aq,
                                                    asof,
                                                    task.cal_file_ord,
                                                    line_ord,
                                                );
                                            }
                                            _ => {
                                                *fb.rejected.entry("malformed_tick").or_insert(0) += 1;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }

                    if shard_ok_for_nifty_close {
                        if let Some((t, c)) = shard_nifty_close {
                            if res.nifty_tick_close.is_none_or(|(pt, _)| t >= pt) {
                                res.nifty_tick_close = Some((t, c));
                            }
                        }
                        if let Some((t, c)) = shard_sensex_close {
                            if res.sensex_tick_close.is_none_or(|(pt, _)| t >= pt) {
                                res.sensex_tick_close = Some((t, c));
                            }
                        }
                        if let Some((t, c)) = shard_vix_close {
                            if res.india_vix_tick_close.is_none_or(|(pt, _)| t >= pt) {
                                res.india_vix_tick_close = Some((t, c));
                            }
                        }
                    }

                    if do_friction {
                        if fric_failed {
                            res.failed_shards.push(task.rel_name.clone());
                        } else if let Some(fb) = fric_buf {
                            for (k, v) in fb.observed {
                                match res.friction_observed.entry(k) {
                                    std::collections::hash_map::Entry::Vacant(e) => {
                                        e.insert(v);
                                    }
                                    std::collections::hash_map::Entry::Occupied(mut o) => {
                                        let prev = o.get();
                                        if v.0 > prev.0
                                            || (v.0 == prev.0 && (v.1, v.2) < (prev.1, prev.2))
                                        {
                                            o.insert(v);
                                        }
                                    }
                                }
                            }
                            for (rk, rv) in fb.rejected {
                                *res.friction_rejected.entry(rk).or_insert(0) += rv;
                            }
                        }
                        // Post-read TOCTOU hash check matching friction.py line 194
                        if let Some(expected_sha) = pre_sha {
                            let post_bytes = fs::read(&task.path)
                                .map_err(|_| "Archive changed during spread measurement".to_string())?;
                            if hash_bytes(&post_bytes) != expected_sha {
                                return Err("Archive changed during spread measurement".into());
                            }
                        }
                    }
                }

                Ok(res)
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    let mut merged = TickChunkResult {
        replay_items: Vec::new(),
        discovered_opt_ids: HashSet::new(),
        valid_option_ticks: 0,
        rejected_option_ticks: 0,
        session_quote_minutes: HashSet::new(),
        minute_quotes: HashMap::new(),
        sensex_valid_option_ticks: 0,
        sensex_rejected_option_ticks: 0,
        sensex_session_quote_minutes: HashSet::new(),
        sensex_minute_quotes: HashMap::new(),
        source_shard_sha256: BTreeMap::new(),
        failed_shards: Vec::new(),
        friction_observed: HashMap::new(),
        friction_rejected: HashMap::new(),
        nifty_tick_close: None,
        sensex_tick_close: None,
        india_vix_tick_close: None,
    };
    for part_res in per_thread {
        let part = part_res?;
        merged.replay_items.extend(part.replay_items);
        merged.discovered_opt_ids.extend(part.discovered_opt_ids);
        merged.valid_option_ticks += part.valid_option_ticks;
        merged.rejected_option_ticks += part.rejected_option_ticks;
        merged.session_quote_minutes.extend(part.session_quote_minutes);
        for (bucket, bmap) in part.minute_quotes {
            let dest_b = merged.minute_quotes.entry(bucket).or_default();
            for (k, v) in bmap {
                match dest_b.entry(k) {
                    std::collections::hash_map::Entry::Vacant(e) => {
                        e.insert(v);
                    }
                    std::collections::hash_map::Entry::Occupied(mut o) => {
                        let prev = o.get();
                        if v.0 > prev.0 || (v.0 == prev.0 && (v.1, v.2) >= (prev.1, prev.2)) {
                            o.insert(v);
                        }
                    }
                }
            }
        }
        merged.sensex_valid_option_ticks += part.sensex_valid_option_ticks;
        merged.sensex_rejected_option_ticks += part.sensex_rejected_option_ticks;
        merged
            .sensex_session_quote_minutes
            .extend(part.sensex_session_quote_minutes);
        for (bucket, bmap) in part.sensex_minute_quotes {
            let dest_b = merged.sensex_minute_quotes.entry(bucket).or_default();
            for (k, v) in bmap {
                match dest_b.entry(k) {
                    std::collections::hash_map::Entry::Vacant(e) => {
                        e.insert(v);
                    }
                    std::collections::hash_map::Entry::Occupied(mut o) => {
                        let prev = o.get();
                        if v.0 > prev.0 || (v.0 == prev.0 && (v.1, v.2) >= (prev.1, prev.2)) {
                            o.insert(v);
                        }
                    }
                }
            }
        }
        merged.source_shard_sha256.extend(part.source_shard_sha256);
        merged.failed_shards.extend(part.failed_shards);
        for (k, v) in part.friction_observed {
            match merged.friction_observed.entry(k) {
                std::collections::hash_map::Entry::Vacant(e) => {
                    e.insert(v);
                }
                std::collections::hash_map::Entry::Occupied(mut o) => {
                    let prev = o.get();
                    if v.0 > prev.0 || (v.0 == prev.0 && (v.1, v.2) < (prev.1, prev.2)) {
                        o.insert(v);
                    }
                }
            }
        }
        for (rk, rv) in part.friction_rejected {
            *merged.friction_rejected.entry(rk).or_insert(0) += rv;
        }
        if let Some((t, c)) = part.nifty_tick_close {
            if merged.nifty_tick_close.is_none_or(|(pt, _)| t >= pt) {
                merged.nifty_tick_close = Some((t, c));
            }
        }
        if let Some((t, c)) = part.sensex_tick_close {
            if merged.sensex_tick_close.is_none_or(|(pt, _)| t >= pt) {
                merged.sensex_tick_close = Some((t, c));
            }
        }
        if let Some((t, c)) = part.india_vix_tick_close {
            if merged.india_vix_tick_close.is_none_or(|(pt, _)| t >= pt) {
                merged.india_vix_tick_close = Some((t, c));
            }
        }
    }
    merged.failed_shards.sort();
    Ok(merged)
}

fn scan_bars_nifty_close(bars_paths: &[PathBuf], day: &str) -> Option<(i64, f64)> {
    let mut best: Option<(i64, f64)> = None;
    for path in bars_paths {
        let Ok(reader) = open_text_reader(path) else {
            continue;
        };
        let mut shard_best: Option<(i64, f64)> = None;
        let mut ok = true;
        for line_res in reader.lines() {
            let Ok(line) = line_res else {
                ok = false;
                break;
            };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                ok = false;
                break;
            };
            let Some(obj) = val.as_object() else {
                ok = false;
                break;
            };
            if obj.get("event_type").and_then(|v| v.as_str()) != Some("BarEvent") {
                continue;
            }
            let Some(p) = obj.get("payload").and_then(|v| v.as_object()) else {
                ok = false;
                break;
            };
            if p.get("instrument_id").and_then(|v| v.as_str()) != Some("NSE:IDX:NIFTY50") {
                continue;
            }
            let Some(ts) = value_to_required_safe_int(p.get("ts_close_ns")) else {
                ok = false;
                break;
            };
            let (y, m, d, _wd, h, min, sec) = ns_to_ist_parts(ts);
            if fmt_ymd(y, m, d) != day || !in_regular_session_hms(h, min, sec) {
                continue;
            }
            let Some(c) = value_to_finite_f64(p.get("close")).filter(|v| *v > 0.0) else {
                continue;
            };
            if shard_best.is_none_or(|(pt, _)| ts >= pt) {
                shard_best = Some((ts, c));
            }
        }
        if ok {
            if let Some((t, c)) = shard_best {
                if best.is_none_or(|(pt, _)| t >= pt) {
                    best = Some((t, c));
                }
            }
        }
    }
    best
}

fn build_day_scan(
    day: &str,
    bars_close: Option<(i64, f64)>,
    chain_out: &ChainScanOutput,
    tick_out: &TickChunkResult,
    scan_sec: f64,
) -> ArchiveDayScan {
    let mut minute_quotes: BTreeMap<String, BTreeMap<String, (i64, f64, f64, i64, i64)>> =
        BTreeMap::new();
    for (bucket, bmap) in &tick_out.minute_quotes {
        let mut dest = BTreeMap::new();
        for (k, &(ts, _fo, _lo, spread, half_bps, bq, aq)) in bmap {
            dest.insert(k.clone(), (ts, spread, half_bps, bq, aq));
        }
        minute_quotes.insert((*bucket).to_string(), dest);
    }
    let mut session_quote_minutes: Vec<String> =
        tick_out.session_quote_minutes.iter().cloned().collect();
    session_quote_minutes.sort();

    let mut sensex_minute_quotes: BTreeMap<String, BTreeMap<String, (i64, f64, f64, i64, i64)>> =
        BTreeMap::new();
    for (bucket, bmap) in &tick_out.sensex_minute_quotes {
        let mut dest = BTreeMap::new();
        for (k, &(ts, _fo, _lo, spread, half_bps, bq, aq)) in bmap {
            dest.insert(k.clone(), (ts, spread, half_bps, bq, aq));
        }
        sensex_minute_quotes.insert((*bucket).to_string(), dest);
    }
    let mut sensex_session_quote_minutes: Vec<String> =
        tick_out.sensex_session_quote_minutes.iter().cloned().collect();
    sensex_session_quote_minutes.sort();

    let mut fric_obs: BTreeMap<String, BTreeMap<u32, (i64, f64)>> = BTreeMap::new();
    for ((iid, min), &(ts, _fo, _lo, half_spread)) in &tick_out.friction_observed {
        fric_obs
            .entry(iid.clone())
            .or_default()
            .insert(*min, (ts, half_spread));
    }
    let mut fric_rej: BTreeMap<String, u64> = BTreeMap::new();
    for (&k, &v) in &tick_out.friction_rejected {
        if v > 0 {
            fric_rej.insert(k.to_string(), v);
        }
    }

    let nifty_close = bars_close
        .or(tick_out.nifty_tick_close)
        .or(chain_out.nifty_chain_close);
    let sensex_close = tick_out.sensex_tick_close.or(chain_out.sensex_chain_close);

    ArchiveDayScan {
        trade_date: day.to_string(),
        fno: FnoCalDayScan {
            chain_snapshots: chain_out.chain_snapshots_cal,
            session_minutes: chain_out.session_minutes.iter().cloned().collect(),
            session_quote_minutes,
            last_snap: chain_out.snaps.last().copied(),
            valid_option_ticks: tick_out.valid_option_ticks,
            rejected_option_ticks: tick_out.rejected_option_ticks,
            minute_quotes,
        },
        sensex_fno: Some(FnoCalDayScan {
            chain_snapshots: chain_out.sensex_chain_snapshots_cal,
            session_minutes: chain_out.sensex_session_minutes.iter().cloned().collect(),
            session_quote_minutes: sensex_session_quote_minutes,
            last_snap: chain_out.sensex_snaps.last().copied(),
            valid_option_ticks: tick_out.sensex_valid_option_ticks,
            rejected_option_ticks: tick_out.sensex_rejected_option_ticks,
            minute_quotes: sensex_minute_quotes,
        }),
        friction: FrictionDayScan {
            source_shard_sha256: tick_out.source_shard_sha256.clone(),
            unreadable_or_mispartitioned_shards: tick_out.failed_shards.clone(),
            observed: fric_obs,
            rejected: fric_rej,
        },
        nifty_close,
        sensex_close,
        india_vix_close: tick_out.india_vix_tick_close,
        scan_sec: (scan_sec * 1000.0).round() / 1000.0,
    }
}

/// Parallel single-pass scan of one `date=YYYY-MM-DD` archive directory for calibration,
/// equity friction, and causal NIFTY spot close.
pub fn scan_archive_day(day_dir: &Path, asof: &str, max_workers: Option<usize>) -> Result<ArchiveDayScan, String> {
    let t0 = Instant::now();
    let dir_name = day_dir
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| format!("Invalid day directory path: {}", day_dir.display()))?;
    let day = dir_name
        .strip_prefix("date=")
        .ok_or_else(|| format!("Expected date=YYYY-MM-DD directory, got {dir_name}"))?;
    let (y, m, d) = parse_ymd(day).ok_or_else(|| format!("Invalid trade date: {day}"))?;
    let start_ns = ist_ymd_hms_to_ns(y, m, d, 9, 15, 0);
    let end_ns = ist_ymd_hms_to_ns(y, m, d, 23, 59, 59) + NS_PER_SEC;

    let files = list_sorted_day_files(day_dir)?;
    let mut chain_paths = Vec::new();
    let mut bars_paths = Vec::new();
    let mut tick_tasks = Vec::new();
    let mut cal_ord = 0usize;
    for (name, path) in files {
        if !is_finalized_jsonl(&name) {
            continue;
        }
        if name.contains("option_chain") {
            chain_paths.push(path.clone());
        }
        if name.starts_with("bars_1m") {
            bars_paths.push(path.clone());
        }
        if name.contains("ticks") {
            let is_friction_gz = name.ends_with(".jsonl.gz");
            tick_tasks.push(TickFileTask {
                path,
                rel_name: format!("{dir_name}/{name}"),
                cal_file_ord: cal_ord,
                replay_file_ord: None,
                is_friction_gz,
            });
            cal_ord += 1;
        }
    }

    let hw = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    let threads = max_workers.unwrap_or(hw).clamp(1, hw.max(1));

    let bars_close = if day <= asof {
        scan_bars_nifty_close(&bars_paths, day)
    } else {
        None
    };
    let default_spec = resolve_replay_underlying("NIFTY")?;
    let chain_out = scan_option_chains_parallel(
        &chain_paths,
        day,
        asof,
        start_ns,
        end_ns,
        false,
        default_spec,
        threads,
    )?;
    let tick_out = scan_ticks_parallel(
        &tick_tasks,
        day,
        asof,
        start_ns,
        end_ns,
        &chain_out.snaps,
        &chain_out.sensex_snaps,
        false,
        default_spec,
        true,
        threads,
    )?;

    Ok(build_day_scan(
        day,
        bars_close,
        &chain_out,
        &tick_out,
        t0.elapsed().as_secs_f64(),
    ))
}

fn run_single_variant_in_memory(
    policy: Policy,
    trade_date: &str,
    start_ns: i64,
    cutoff_ns: i64,
    instruments: &[Instrument],
    events: &[FastEvent],
    variant: &FastAuditVariantReq,
) -> Result<FastVariantResult, String> {
    if !valid_identifier(&variant.session_id) {
        return Err(format!(
            "Invalid paper-session identifier: {}",
            variant.session_id
        ));
    }
    let t0 = Instant::now();
    let mut pol = policy;
    pol.simulation.conservative_bar_fills = false;
    let mut reg = InstrumentRegistry::new();
    for inst in instruments {
        reg.register(inst.clone());
    }
    let mut kernel = TradingKernel::new(pol, start_ns, reg, false, variant.seed);
    match &variant.strategy {
        SessionStrategySpec::NiftyVrpIronCondor(cfg) => {
            kernel.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg.clone())));
        }
    }

    let mut last_market: HashMap<String, i64> = HashMap::with_capacity(64);
    let mut stopping = false;
    let mut closed = false;
    let mut prev_fills_count = 0usize;
    let mut recon_dirty = false;

    for ev in events {
        let (ey, em, ed, _, _, _, _) = ns_to_ist_parts(ev.observed_ns);
        if closed || ev.observed_ns < kernel.clock.now_ns() || fmt_ymd(ey, em, ed) != trade_date {
            return Err(
                "Invalid input identity, backwards clock, session date or closed session".into(),
            );
        }
        kernel.clock.advance_to(ev.observed_ns)?;
        if !kernel.cache.orders.is_empty() && ev.observed_ns >= cutoff_ns {
            let cancel: Vec<String> = kernel
                .cache
                .active_orders(None)
                .into_iter()
                .filter(|o| !o.reduce_only)
                .map(|o| o.client_order_id)
                .collect();
            for id in cancel {
                kernel.cancel_paper_order(&id, "PAPER_ENTRY_EXPIRED_OR_CUTOFF");
            }
        }
        kernel.feed_event(KernelEvent::Timer {
            ts_ns: ev.observed_ns,
        });
        match &ev.kind {
            FastEventKind::Tick(t) => {
                let is_ref = t.instrument_id.starts_with("NSE:IDX:")
                    || t.instrument_id.starts_with("BSE:IDX:");
                let bad = !t.ltp.is_positive()
                    || t.bid.0 < 0
                    || t.ask.0 < 0
                    || t.bid_qty < 0
                    || t.ask_qty < 0
                    || t.volume < 0
                    || t.iv.is_some_and(|x| !x.is_finite())
                    || t.delta.is_some_and(|x| !x.is_finite())
                    || (!is_ref && kernel.cache.instruments.get(&t.instrument_id).is_none())
                    || t.ts_event_ns > ev.observed_ns
                    || t.ts_event_ns < start_ns
                    || last_market
                        .get(&t.instrument_id)
                        .is_some_and(|prev| t.ts_event_ns < *prev);
                if !bad {
                    last_market.insert(t.instrument_id.clone(), t.ts_event_ns);
                    kernel.feed_event(KernelEvent::Tick(t.clone()));
                }
            }
            FastEventKind::OptionChain(c) => {
                let chain_key = format!("CHAIN:{}:{}", c.underlying.to_uppercase(), c.expiry);
                let bad = c.underlying.is_empty()
                    || c.expiry.is_empty()
                    || !c.spot_price.is_positive()
                    || c.strikes.is_empty()
                    || c.ts_event_ns > ev.observed_ns
                    || c.ts_event_ns < start_ns
                    || last_market
                        .get(&chain_key)
                        .is_some_and(|prev| c.ts_event_ns < *prev);
                if !bad {
                    last_market.insert(chain_key, c.ts_event_ns);
                    kernel.feed_event(KernelEvent::OptionChain(c.clone()));
                }
            }
            FastEventKind::Timer => {}
            FastEventKind::Stop => {
                stopping = true;
                kernel.halt_paper_session("PAPER_STOP_REQUESTED");
            }
        }
        if recon_dirty || kernel.cache.fills.len() != prev_fills_count {
            prev_fills_count = kernel.cache.fills.len();
            recon_dirty = !kernel.reconcile_now();
        }
        if stopping {
            let open_pos = kernel.cache.open_positions(None);
            let act_ord = kernel.cache.active_orders(None);
            closed = open_pos.is_empty() && act_ord.is_empty();
        }
    }

    let report: ReplayReport = kernel.report(events.len());
    let positions: Vec<Position> = kernel.cache.open_positions(None);
    let active_orders = kernel.cache.active_orders(None);
    let final_closed = stopping && positions.is_empty() && active_orders.is_empty();
    let fno = report
        .books
        .get("index_fno")
        .ok_or_else(|| "Missing index_fno book summary".to_string())?;
    let remaining_exposure: Vec<RemainingExposure> = positions
        .into_iter()
        .filter(|p| p.net_qty != 0)
        .map(|p| RemainingExposure {
            instrument_id: p.instrument_id,
            net_qty: p.net_qty,
        })
        .collect();

    Ok(FastVariantResult {
        key: variant.key.clone(),
        session_id: variant.session_id.clone(),
        instruments_registered: instruments.len(),
        events_submitted: events.len(),
        verified_seq: events.len() as u64,
        orders_total: report.orders_total,
        fills_total: report.fills_total,
        gross_pnl_inr: fno.gross_pnl,
        slippage_drag_already_in_gross_inr: fno.total_slippage,
        fees_2026_inr: fno.total_fees,
        net_pnl_inr: fno.net_pnl,
        open_positions: fno.open_positions,
        remaining_exposure,
        flat: fno.open_positions == 0,
        reconcile_clean: report.reconcile_clean,
        journal_closed: final_closed,
        replay_sec: (t0.elapsed().as_secs_f64() * 1000.0).round() / 1000.0,
        last_skip_reason: report.last_skip_reason,
        last_exit_reason: report.last_exit_reason,
        skip_reason_counts: report.skip_reason_counts,
        risk_rejections: report.risk_rejections,
        last_risk_rejection: report.last_risk_rejection,
    })
}

/// Unified single-pass parallel F&O post-session audit:
/// 1. Validates paper-only policy & defined-risk option hedge invariants.
/// 2. Decodes & sorts today's archived shards ONCE in parallel across CPU cores
///    (optionally computing today's calibration/friction/close scan in the same pass).
/// 3. Runs all requested VRP strategy presets concurrently against the shared in-memory event slice.
pub fn run_fast_fno_audit(req: FastFnoAuditRequest) -> Result<FastFnoAuditResponse, String> {
    let policy_str = serde_json::to_string(&req.policy)
        .map_err(|e| format!("Invalid policy JSON: {e}"))?;
    let policy = Policy::from_json_str(&policy_str)?;
    policy.validate_paper_execution()?;
    policy.validate_required_books(&["index_fno"])?;
    let fno_ok = policy
        .books
        .get("index_fno")
        .is_some_and(|b| b.require_defined_risk_hedges_for_shorts);
    if !fno_ok {
        return Err("IndexOption paper sessions require defined-risk hedges for shorts".into());
    }

    let day_dir = PathBuf::from(&req.archive_day_dir);
    let (y, m, d) =
        parse_ymd(&req.trade_date).ok_or_else(|| format!("Invalid trade_date: {}", req.trade_date))?;
    let start_ns = ist_ymd_hms_to_ns(y, m, d, 9, 15, 0);
    let end_ns = ist_ymd_hms_to_ns(y, m, d, 23, 59, 59) + NS_PER_SEC;
    let t_1510 = ist_ymd_hms_to_ns(y, m, d, 15, 10, 0);
    let t_1512 = ist_ymd_hms_to_ns(y, m, d, 15, 12, 0);
    let (ch, cm, cs) = parse_hms(&policy.sebi_and_session.no_new_entries_ist)
        .ok_or_else(|| "Invalid no_new_entries_ist".to_string())?;
    let cutoff_ns = ist_ymd_hms_to_ns(y, m, d, ch, cm, cs);

    let hw = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    let io_threads = req.max_workers.unwrap_or(hw).clamp(1, hw.max(1));
    let replay_threads = req
        .max_workers
        .unwrap_or(req.variants.len().max(1))
        .clamp(1, req.variants.len().max(1));

    let replay_spec = resolve_replay_underlying(&req.underlying)?;
    let t_prep0 = Instant::now();
    let recorded_meta = load_recorded_option_metadata(&day_dir, replay_spec.opt_prefix);
    let files = list_sorted_day_files(&day_dir)?;
    let dir_name = day_dir
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(&req.trade_date)
        .to_string();

    let mut chain_paths = Vec::new();
    let mut bars_paths = Vec::new();
    let mut native_names: Vec<(String, PathBuf)> = Vec::new();
    let mut legacy_names: Vec<(String, PathBuf)> = Vec::new();
    let mut all_tick_files: Vec<(String, PathBuf)> = Vec::new();

    for (name, path) in files {
        if !is_finalized_jsonl(&name) {
            continue;
        }
        if name.contains("option_chain")
            && (req.include_day_scan || !chain_shard_belongs_to_other_underlying(&path, replay_spec))
        {
            chain_paths.push(path.clone());
        }
        if name.starts_with("bars_1m") {
            bars_paths.push(path.clone());
        }
        if name.starts_with("ws_ticks-") {
            native_names.push((name.clone(), path.clone()));
        } else if name.contains("option_ticks") {
            legacy_names.push((name.clone(), path.clone()));
        }
        if name.contains("ticks") {
            all_tick_files.push((name, path));
        }
    }

    let mut replay_ord_map: HashMap<String, usize> = HashMap::new();
    for (idx, (name, _)) in native_names.iter().enumerate() {
        replay_ord_map.insert(name.clone(), idx);
    }
    let native_count = native_names.len();
    for (idx, (name, _)) in legacy_names.iter().enumerate() {
        replay_ord_map.insert(name.clone(), native_count + idx);
    }

    let tick_tasks: Vec<TickFileTask> = all_tick_files
        .into_iter()
        .enumerate()
        .map(|(cal_ord, (name, path))| {
            let replay_file_ord = replay_ord_map.get(&name).copied();
            let is_friction_gz = name.ends_with(".jsonl.gz");
            TickFileTask {
                path,
                rel_name: format!("{dir_name}/{name}"),
                cal_file_ord: cal_ord,
                replay_file_ord,
                is_friction_gz,
            }
        })
        .collect();

    let bars_close = if req.include_day_scan {
        scan_bars_nifty_close(&bars_paths, &req.trade_date)
    } else {
        None
    };

    let chain_out = scan_option_chains_parallel(
        &chain_paths,
        &req.trade_date,
        &req.asof,
        start_ns,
        end_ns,
        true,
        replay_spec,
        io_threads,
    )?;
    let mut tick_out = scan_ticks_parallel(
        &tick_tasks,
        &req.trade_date,
        &req.asof,
        start_ns,
        end_ns,
        &chain_out.snaps,
        &chain_out.sensex_snaps,
        true,
        replay_spec,
        req.include_day_scan,
        io_threads,
    )?;

    let mut instruments_by_id: BTreeMap<String, Instrument> = BTreeMap::new();
    for oid in tick_out
        .discovered_opt_ids
        .iter()
        .chain(chain_out.discovered_opt_ids.iter())
    {
        if !instruments_by_id.contains_key(oid) {
            if let Some(inst) = recorded_meta
                .get(oid)
                .cloned()
                .or_else(|| infer_option_instrument(oid))
            {
                instruments_by_id.insert(oid.clone(), inst);
            }
        }
    }
    if instruments_by_id.is_empty() {
        return Err(format!(
            "No {} instruments or snapshots found in {}",
            replay_spec.opt_prefix.trim_end_matches(':'),
            day_dir.display()
        ));
    }
    let instruments: Vec<Instrument> = instruments_by_id.into_values().collect();
    // Enforce exact SessionSpec::policy() instrument & count invariants.
    if instruments.len() > 250 {
        return Err("Invalid paper instrument count".into());
    }
    for inst in &instruments {
        let valid_id = (inst.canonical_id.starts_with("NFO:OPT:")
            || inst.canonical_id.starts_with("BFO:OPT:"))
            && inst.expiry.is_some()
            && inst.strike.is_some()
            && inst.right.is_some();
        if !valid_id || !inst.tick_size.is_positive() || inst.lot_size <= 0 {
            return Err("Invalid or duplicate paper instrument specification".into());
        }
    }

    let day_scan = if req.include_day_scan {
        Some(build_day_scan(
            &req.trade_date,
            bars_close,
            &chain_out,
            &tick_out,
            t_prep0.elapsed().as_secs_f64(),
        ))
    } else {
        None
    };

    // Merge ticks + chains + 15:10/15:12 timers, sort deterministically, and adjacent-dedupe ticks
    let mut all_items = Vec::with_capacity(tick_out.replay_items.len() + chain_out.replay_items.len() + 2);
    all_items.append(&mut tick_out.replay_items);
    all_items.extend(chain_out.replay_items);
    all_items.push(RawReplayItem {
        ts_ns: t_1510,
        prio: 0,
        sort_id: "TIMER_1510".into(),
        file_ord: usize::MAX - 1,
        line_ord: 0,
        is_option: false,
        is_exec: false,
        dedupe: (0, 0, 0, 0, 0, 0, 0),
        kind: FastEventKind::Timer,
    });
    all_items.push(RawReplayItem {
        ts_ns: t_1512,
        prio: 0,
        sort_id: "TIMER_1512".into(),
        file_ord: usize::MAX,
        line_ord: 0,
        is_option: false,
        is_exec: false,
        dedupe: (0, 0, 0, 0, 0, 0, 0),
        kind: FastEventKind::Timer,
    });

    all_items.sort_unstable_by(|a, b| {
        a.ts_ns
            .cmp(&b.ts_ns)
            .then_with(|| a.prio.cmp(&b.prio))
            .then_with(|| a.sort_id.cmp(&b.sort_id))
            .then_with(|| a.file_ord.cmp(&b.file_ord))
            .then_with(|| a.line_ord.cmp(&b.line_ord))
    });

    let mut events: Vec<FastEvent> = Vec::with_capacity(all_items.len() + 1);
    let mut option_ticks_loaded = 0u64;
    let mut executable_option_ticks = 0u64;
    let mut spot_ticks_loaded = 0u64;
    let mut last_ts = start_ns;
    let mut prev_grp: Option<(i64, String)> = None;
    let mut seen_in_grp: HashSet<(u64, u64, u64, i64, i64, i64, i64)> = HashSet::new();

    for item in all_items {
        if item.prio == 1 {
            let is_spot_tick = item.sort_id == replay_spec.spot_id;
            let same_grp = prev_grp
                .as_ref()
                .is_some_and(|(pt, pid)| *pt == item.ts_ns && *pid == item.sort_id);
            if !same_grp {
                prev_grp = Some((item.ts_ns, item.sort_id));
                seen_in_grp.clear();
            }
            if !seen_in_grp.insert(item.dedupe) {
                continue;
            }
            if item.is_option {
                option_ticks_loaded += 1;
                if item.is_exec {
                    executable_option_ticks += 1;
                }
            } else if is_spot_tick {
                spot_ticks_loaded += 1;
            }
        }
        if item.ts_ns > last_ts {
            last_ts = item.ts_ns;
        }
        events.push(FastEvent {
            observed_ns: item.ts_ns,
            kind: item.kind,
        });
    }

    let t_stop = last_ts.max(t_1512) + NS_PER_SEC;
    events.push(FastEvent {
        observed_ns: t_stop,
        kind: FastEventKind::Stop,
    });

    let quote_coverage = QuoteCoverage {
        native_tick_shards: native_names.len(),
        legacy_tick_shards: legacy_names.len(),
        option_ticks_loaded,
        executable_option_ticks,
        spot_ticks_loaded,
        missing_spot_ticks: spot_ticks_loaded == 0,
        chain_snapshots_loaded: chain_out.chain_snapshots_replay,
        used_recorded_instruments_meta: !recorded_meta.is_empty(),
    };
    let prep_sec = (t_prep0.elapsed().as_secs_f64() * 1000.0).round() / 1000.0;

    // Run variants in parallel (bounded by replay_threads)
    let t_rep0 = Instant::now();
    let trade_date_ref = req.trade_date.as_str();
    let variant_results: Vec<FastVariantResult> = if replay_threads <= 1 || req.variants.len() <= 1
    {
        let mut out = Vec::with_capacity(req.variants.len());
        for v in &req.variants {
            out.push(run_single_variant_in_memory(
                policy.clone(),
                trade_date_ref,
                start_ns,
                cutoff_ns,
                &instruments,
                &events,
                v,
            )?);
        }
        out
    } else {
        let mut results: Vec<Option<Result<FastVariantResult, String>>> =
            (0..req.variants.len()).map(|_| None).collect();
        for wave_start in (0..req.variants.len()).step_by(replay_threads) {
            let wave_end = (wave_start + replay_threads).min(req.variants.len());
            let wave_res: Vec<Result<FastVariantResult, String>> = std::thread::scope(|s| {
                let mut handles = Vec::with_capacity(wave_end - wave_start);
                for v in &req.variants[wave_start..wave_end] {
                    let pol_c = policy.clone();
                    let inst_ref = &instruments;
                    let ev_ref = &events;
                    handles.push(s.spawn(move || {
                        run_single_variant_in_memory(
                            pol_c,
                            trade_date_ref,
                            start_ns,
                            cutoff_ns,
                            inst_ref,
                            ev_ref,
                            v,
                        )
                    }));
                }
                handles.into_iter().map(|h| h.join().unwrap()).collect()
            });
            for (offset, r) in wave_res.into_iter().enumerate() {
                results[wave_start + offset] = Some(r);
            }
        }
        let mut out = Vec::with_capacity(req.variants.len());
        for r in results {
            out.push(r.unwrap()?);
        }
        out
    };
    let replay_wall_sec = (t_rep0.elapsed().as_secs_f64() * 1000.0).round() / 1000.0;

    // Ensure MarketMode import is honored cleanly
    let _ = MarketMode::TickQuotes;

    Ok(FastFnoAuditResponse {
        trade_date: req.trade_date,
        instruments,
        events_total: events.len(),
        quote_coverage,
        prep_sec,
        replay_wall_sec,
        variants: variant_results,
        day_scan,
    })
}

fn run_single_chained_variant_in_memory(
    policy: Policy,
    trade_dates: &[String],
    day_boundaries: &[(usize, i64)], // (exclusive_end_idx, cutoff_ns) per day
    start_ns: i64,
    instruments: &[Instrument],
    events: &[FastEvent],
    variant: &FastAuditVariantReq,
) -> Result<FastChainedVariantResult, String> {
    if !valid_identifier(&variant.session_id) {
        return Err(format!(
            "Invalid paper-session identifier: {}",
            variant.session_id
        ));
    }
    let t0 = Instant::now();
    let mut pol = policy;
    pol.simulation.conservative_bar_fills = false;
    let mut reg = InstrumentRegistry::new();
    for inst in instruments {
        reg.register(inst.clone());
    }
    let mut kernel = TradingKernel::new(pol, start_ns, reg, false, variant.seed);
    match &variant.strategy {
        SessionStrategySpec::NiftyVrpIronCondor(cfg) => {
            if !cfg.allow_overnight_carry {
                return Err(format!(
                    "Chained NRML audit variant '{}' must enable allow_overnight_carry",
                    variant.key
                ));
            }
            kernel.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg.clone())));
        }
    }

    let allowed_dates: HashSet<&str> = trade_dates.iter().map(|s| s.as_str()).collect();
    let mut last_market: HashMap<String, i64> = HashMap::with_capacity(64);
    let mut stopping = false;
    let mut closed = false;
    let mut prev_fills_count = 0usize;
    let mut recon_dirty = false;

    let entry_day_end_idx = day_boundaries.first().map(|(end_idx, _)| *end_idx).unwrap_or(0);
    let entry_date = trade_dates.first().cloned().unwrap_or_default();
    let exit_date = trade_dates.last().cloned().unwrap_or_default();
    let mut carried_overnight_legs: Vec<RemainingExposure> = Vec::new();
    let mut overnight_carry_verified = false;
    let mut captured_overnight = false;
    let mut cur_day_idx = 0usize;

    for (ev_idx, ev) in events.iter().enumerate() {
        while cur_day_idx + 1 < day_boundaries.len() && ev_idx >= day_boundaries[cur_day_idx].0 {
            if cur_day_idx == 0 && !captured_overnight {
                let open_fno = kernel.cache.open_positions(Some("index_fno"));
                overnight_carry_verified = !open_fno.is_empty()
                    && open_fno.iter().all(|p| {
                        kernel
                            .risk
                            .can_carry_position_overnight_nrml(p, &entry_date, &kernel.cache)
                    });
                carried_overnight_legs = open_fno
                    .into_iter()
                    .filter(|p| p.net_qty != 0)
                    .map(|p| RemainingExposure {
                        instrument_id: p.instrument_id,
                        net_qty: p.net_qty,
                    })
                    .collect();
                captured_overnight = true;
            }
            cur_day_idx += 1;
        }
        let cutoff_ns = day_boundaries[cur_day_idx].1;
        let (ey, em, ed, _, _, _, _) = ns_to_ist_parts(ev.observed_ns);
        let ev_day = fmt_ymd(ey, em, ed);
        if closed || ev.observed_ns < kernel.clock.now_ns() || !allowed_dates.contains(ev_day.as_str())
        {
            return Err(
                "Invalid input identity, backwards clock, session date or closed session".into(),
            );
        }
        kernel.clock.advance_to(ev.observed_ns)?;
        if !kernel.cache.orders.is_empty() && ev.observed_ns >= cutoff_ns {
            let cancel: Vec<String> = kernel
                .cache
                .active_orders(None)
                .into_iter()
                .filter(|o| !o.reduce_only)
                .map(|o| o.client_order_id)
                .collect();
            for id in cancel {
                kernel.cancel_paper_order(&id, "PAPER_ENTRY_EXPIRED_OR_CUTOFF");
            }
        }
        kernel.feed_event(KernelEvent::Timer {
            ts_ns: ev.observed_ns,
        });
        match &ev.kind {
            FastEventKind::Tick(t) => {
                let is_ref = t.instrument_id.starts_with("NSE:IDX:")
                    || t.instrument_id.starts_with("BSE:IDX:");
                let bad = !t.ltp.is_positive()
                    || t.bid.0 < 0
                    || t.ask.0 < 0
                    || t.bid_qty < 0
                    || t.ask_qty < 0
                    || t.volume < 0
                    || t.iv.is_some_and(|x| !x.is_finite())
                    || t.delta.is_some_and(|x| !x.is_finite())
                    || (!is_ref && kernel.cache.instruments.get(&t.instrument_id).is_none())
                    || t.ts_event_ns > ev.observed_ns
                    || t.ts_event_ns < start_ns
                    || last_market
                        .get(&t.instrument_id)
                        .is_some_and(|prev| t.ts_event_ns < *prev);
                if !bad {
                    last_market.insert(t.instrument_id.clone(), t.ts_event_ns);
                    kernel.feed_event(KernelEvent::Tick(t.clone()));
                }
            }
            FastEventKind::OptionChain(c) => {
                let chain_key = format!("CHAIN:{}:{}", c.underlying.to_uppercase(), c.expiry);
                let bad = c.underlying.is_empty()
                    || c.expiry.is_empty()
                    || !c.spot_price.is_positive()
                    || c.strikes.is_empty()
                    || c.ts_event_ns > ev.observed_ns
                    || c.ts_event_ns < start_ns
                    || last_market
                        .get(&chain_key)
                        .is_some_and(|prev| c.ts_event_ns < *prev);
                if !bad {
                    last_market.insert(chain_key, c.ts_event_ns);
                    kernel.feed_event(KernelEvent::OptionChain(c.clone()));
                }
            }
            FastEventKind::Timer => {}
            FastEventKind::Stop => {
                stopping = true;
                kernel.halt_paper_session("PAPER_STOP_REQUESTED");
            }
        }
        if recon_dirty || kernel.cache.fills.len() != prev_fills_count {
            prev_fills_count = kernel.cache.fills.len();
            recon_dirty = !kernel.reconcile_now();
        }
        if stopping {
            let open_pos = kernel.cache.open_positions(None);
            let act_ord = kernel.cache.active_orders(None);
            closed = open_pos.is_empty() && act_ord.is_empty();
        }
        if !captured_overnight && ev_idx + 1 == entry_day_end_idx {
            let open_fno = kernel.cache.open_positions(Some("index_fno"));
            overnight_carry_verified = !open_fno.is_empty()
                && open_fno.iter().all(|p| {
                    kernel
                        .risk
                        .can_carry_position_overnight_nrml(p, &entry_date, &kernel.cache)
                });
            carried_overnight_legs = open_fno
                .into_iter()
                .filter(|p| p.net_qty != 0)
                .map(|p| RemainingExposure {
                    instrument_id: p.instrument_id,
                    net_qty: p.net_qty,
                })
                .collect();
            captured_overnight = true;
        }
    }

    let report: ReplayReport = kernel.report(events.len());
    let positions: Vec<Position> = kernel.cache.open_positions(None);
    let active_orders = kernel.cache.active_orders(None);
    let final_closed = stopping && positions.is_empty() && active_orders.is_empty();
    let fno = report
        .books
        .get("index_fno")
        .ok_or_else(|| "Missing index_fno book summary".to_string())?;
    let remaining_exposure: Vec<RemainingExposure> = positions
        .into_iter()
        .filter(|p| p.net_qty != 0)
        .map(|p| RemainingExposure {
            instrument_id: p.instrument_id,
            net_qty: p.net_qty,
        })
        .collect();

    Ok(FastChainedVariantResult {
        base: FastVariantResult {
            key: variant.key.clone(),
            session_id: variant.session_id.clone(),
            instruments_registered: instruments.len(),
            events_submitted: events.len(),
            verified_seq: events.len() as u64,
            orders_total: report.orders_total,
            fills_total: report.fills_total,
            gross_pnl_inr: fno.gross_pnl,
            slippage_drag_already_in_gross_inr: fno.total_slippage,
            fees_2026_inr: fno.total_fees,
            net_pnl_inr: fno.net_pnl,
            open_positions: fno.open_positions,
            remaining_exposure,
            flat: fno.open_positions == 0,
            reconcile_clean: report.reconcile_clean,
            journal_closed: final_closed,
            replay_sec: (t0.elapsed().as_secs_f64() * 1000.0).round() / 1000.0,
            last_skip_reason: report.last_skip_reason,
            last_exit_reason: report.last_exit_reason,
            skip_reason_counts: report.skip_reason_counts,
            risk_rejections: report.risk_rejections,
            last_risk_rejection: report.last_risk_rejection,
        },
        product_type: "NRML".to_string(),
        entry_date,
        exit_date,
        carried_overnight_positions: carried_overnight_legs.len(),
        carried_overnight_legs,
        overnight_carry_verified,
    })
}

/// Multi-day chained NRML replay (`1-DTE -> 0-DTE`) through a single continuous `TradingKernel`.
/// Strictly paper-only (`live_execution_enabled = false`), preserving 15:10 entry cutoffs on every
/// session and unconditional 15:12 hard auto-flatten on expiry day (`0-DTE`) or unhedged positions.
pub fn run_fast_fno_chained_audit(
    req: FastFnoChainedAuditRequest,
) -> Result<FastFnoChainedAuditResponse, String> {
    if req.days.len() < 2 {
        return Err("Chained NRML audit requires at least 2 archived days (e.g. 1-DTE + 0-DTE)".into());
    }
    if req.variants.is_empty() {
        return Err("Chained NRML audit requires at least one strategy variant".into());
    }
    let policy_str =
        serde_json::to_string(&req.policy).map_err(|e| format!("Invalid policy JSON: {e}"))?;
    let policy = Policy::from_json_str(&policy_str)?;
    policy.validate_paper_execution()?;
    policy.validate_required_books(&["index_fno"])?;
    let fno_ok = policy
        .books
        .get("index_fno")
        .is_some_and(|b| b.require_defined_risk_hedges_for_shorts);
    if !fno_ok {
        return Err("IndexOption paper sessions require defined-risk hedges for shorts".into());
    }
    let (ch, cm, cs) = parse_hms(&policy.sebi_and_session.no_new_entries_ist)
        .ok_or_else(|| "Invalid no_new_entries_ist".to_string())?;

    let mut trade_dates: Vec<String> = Vec::with_capacity(req.days.len());
    for (idx, d_in) in req.days.iter().enumerate() {
        if parse_ymd(&d_in.trade_date).is_none() {
            return Err(format!("Invalid trade_date: {}", d_in.trade_date));
        }
        if idx > 0 && d_in.trade_date <= req.days[idx - 1].trade_date {
            return Err(format!(
                "Chained days must be strictly ascending: {} <= {}",
                d_in.trade_date,
                req.days[idx - 1].trade_date
            ));
        }
        trade_dates.push(d_in.trade_date.clone());
    }

    let replay_spec = resolve_replay_underlying(&req.underlying)?;
    let hw = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    let io_threads = req.max_workers.unwrap_or(hw).clamp(1, hw.max(1));
    let replay_threads = req
        .max_workers
        .unwrap_or(req.variants.len().max(1))
        .clamp(1, req.variants.len().max(1));

    let t_prep0 = Instant::now();
    let mut instruments_by_id: BTreeMap<String, Instrument> = BTreeMap::new();
    let mut events: Vec<FastEvent> = Vec::new();
    let mut day_boundaries: Vec<(usize, i64)> = Vec::with_capacity(req.days.len());
    let mut quote_coverage_by_day: BTreeMap<String, QuoteCoverage> = BTreeMap::new();
    let mut global_start_ns = 0i64;
    let mut last_ts = 0i64;
    let mut final_t_1512 = 0i64;
    let mut final_day_max_ns = 0i64;

    for (day_idx, d_in) in req.days.iter().enumerate() {
        let day_dir = PathBuf::from(&d_in.archive_day_dir);
        let (y, m, d) = parse_ymd(&d_in.trade_date)
            .ok_or_else(|| format!("Invalid trade_date: {}", d_in.trade_date))?;
        let day_start_ns = ist_ymd_hms_to_ns(y, m, d, 9, 15, 0);
        let day_end_ns = ist_ymd_hms_to_ns(y, m, d, 23, 59, 59) + NS_PER_SEC;
        let t_1510 = ist_ymd_hms_to_ns(y, m, d, 15, 10, 0);
        let t_1512 = ist_ymd_hms_to_ns(y, m, d, 15, 12, 0);
        let cutoff_ns = ist_ymd_hms_to_ns(y, m, d, ch, cm, cs);
        if day_idx == 0 {
            global_start_ns = day_start_ns;
            last_ts = day_start_ns;
        }
        final_t_1512 = t_1512;
        final_day_max_ns = ist_ymd_hms_to_ns(y, m, d, 23, 59, 59);

        let recorded_meta = load_recorded_option_metadata(&day_dir, replay_spec.opt_prefix);
        let files = list_sorted_day_files(&day_dir)?;
        let dir_name = day_dir
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(&d_in.trade_date)
            .to_string();

        let mut chain_paths = Vec::new();
        let mut native_names: Vec<(String, PathBuf)> = Vec::new();
        let mut legacy_names: Vec<(String, PathBuf)> = Vec::new();
        let mut all_tick_files: Vec<(String, PathBuf)> = Vec::new();

        for (name, path) in files {
            if !is_finalized_jsonl(&name) {
                continue;
            }
            if name.contains("option_chain")
                && !chain_shard_belongs_to_other_underlying(&path, replay_spec)
            {
                chain_paths.push(path.clone());
            }
            if name.starts_with("ws_ticks-") {
                native_names.push((name.clone(), path.clone()));
            } else if name.contains("option_ticks") {
                legacy_names.push((name.clone(), path.clone()));
            }
            if name.contains("ticks") {
                all_tick_files.push((name, path));
            }
        }

        let mut replay_ord_map: HashMap<String, usize> = HashMap::new();
        for (idx, (name, _)) in native_names.iter().enumerate() {
            replay_ord_map.insert(name.clone(), idx);
        }
        let native_count = native_names.len();
        for (idx, (name, _)) in legacy_names.iter().enumerate() {
            replay_ord_map.insert(name.clone(), native_count + idx);
        }

        let tick_tasks: Vec<TickFileTask> = all_tick_files
            .into_iter()
            .enumerate()
            .map(|(cal_ord, (name, path))| {
                let replay_file_ord = replay_ord_map.get(&name).copied();
                let is_friction_gz = name.ends_with(".jsonl.gz");
                TickFileTask {
                    path,
                    rel_name: format!("{dir_name}/{name}"),
                    cal_file_ord: cal_ord,
                    replay_file_ord,
                    is_friction_gz,
                }
            })
            .collect();

        let chain_out = scan_option_chains_parallel(
            &chain_paths,
            &d_in.trade_date,
            &req.asof,
            day_start_ns,
            day_end_ns,
            true,
            replay_spec,
            io_threads,
        )?;
        let mut tick_out = scan_ticks_parallel(
            &tick_tasks,
            &d_in.trade_date,
            &req.asof,
            day_start_ns,
            day_end_ns,
            &chain_out.snaps,
            &chain_out.sensex_snaps,
            true,
            replay_spec,
            false,
            io_threads,
        )?;

        for oid in tick_out
            .discovered_opt_ids
            .iter()
            .chain(chain_out.discovered_opt_ids.iter())
        {
            if !instruments_by_id.contains_key(oid) {
                if let Some(inst) = recorded_meta
                    .get(oid)
                    .cloned()
                    .or_else(|| infer_option_instrument(oid))
                {
                    instruments_by_id.insert(oid.clone(), inst);
                }
            }
        }

        let mut day_items =
            Vec::with_capacity(tick_out.replay_items.len() + chain_out.replay_items.len() + 2);
        day_items.append(&mut tick_out.replay_items);
        day_items.extend(chain_out.replay_items);
        day_items.push(RawReplayItem {
            ts_ns: t_1510,
            prio: 0,
            sort_id: "TIMER_1510".into(),
            file_ord: usize::MAX - 1,
            line_ord: 0,
            is_option: false,
            is_exec: false,
            dedupe: (0, 0, 0, 0, 0, 0, 0),
            kind: FastEventKind::Timer,
        });
        day_items.push(RawReplayItem {
            ts_ns: t_1512,
            prio: 0,
            sort_id: "TIMER_1512".into(),
            file_ord: usize::MAX,
            line_ord: 0,
            is_option: false,
            is_exec: false,
            dedupe: (0, 0, 0, 0, 0, 0, 0),
            kind: FastEventKind::Timer,
        });

        day_items.sort_unstable_by(|a, b| {
            a.ts_ns
                .cmp(&b.ts_ns)
                .then_with(|| a.prio.cmp(&b.prio))
                .then_with(|| a.sort_id.cmp(&b.sort_id))
                .then_with(|| a.file_ord.cmp(&b.file_ord))
                .then_with(|| a.line_ord.cmp(&b.line_ord))
        });

        let mut option_ticks_loaded = 0u64;
        let mut executable_option_ticks = 0u64;
        let mut spot_ticks_loaded = 0u64;
        let mut prev_grp: Option<(i64, String)> = None;
        let mut seen_in_grp: HashSet<(u64, u64, u64, i64, i64, i64, i64)> = HashSet::new();

        for item in day_items {
            if item.prio == 1 {
                let is_spot_tick = item.sort_id == replay_spec.spot_id;
                let same_grp = prev_grp
                    .as_ref()
                    .is_some_and(|(pt, pid)| *pt == item.ts_ns && *pid == item.sort_id);
                if !same_grp {
                    prev_grp = Some((item.ts_ns, item.sort_id));
                    seen_in_grp.clear();
                }
                if !seen_in_grp.insert(item.dedupe) {
                    continue;
                }
                if item.is_option {
                    option_ticks_loaded += 1;
                    if item.is_exec {
                        executable_option_ticks += 1;
                    }
                } else if is_spot_tick {
                    spot_ticks_loaded += 1;
                }
            }
            if item.ts_ns > last_ts {
                last_ts = item.ts_ns;
            }
            events.push(FastEvent {
                observed_ns: item.ts_ns,
                kind: item.kind,
            });
        }

        day_boundaries.push((events.len(), cutoff_ns));
        quote_coverage_by_day.insert(
            d_in.trade_date.clone(),
            QuoteCoverage {
                native_tick_shards: native_names.len(),
                legacy_tick_shards: legacy_names.len(),
                option_ticks_loaded,
                executable_option_ticks,
                spot_ticks_loaded,
                missing_spot_ticks: spot_ticks_loaded == 0,
                chain_snapshots_loaded: chain_out.chain_snapshots_replay,
                used_recorded_instruments_meta: !recorded_meta.is_empty(),
            },
        );
    }

    if instruments_by_id.is_empty() {
        return Err(format!(
            "No {} instruments or snapshots found across chained days",
            replay_spec.opt_prefix.trim_end_matches(':')
        ));
    }
    let instruments: Vec<Instrument> = instruments_by_id.into_values().collect();
    let max_instruments = 250 * req.days.len();
    if instruments.len() > max_instruments {
        return Err(format!(
            "Invalid chained paper instrument count ({} > {max_instruments})",
            instruments.len()
        ));
    }
    for inst in &instruments {
        let valid_id = (inst.canonical_id.starts_with("NFO:OPT:")
            || inst.canonical_id.starts_with("BFO:OPT:"))
            && inst.expiry.is_some()
            && inst.strike.is_some()
            && inst.right.is_some();
        if !valid_id || !inst.tick_size.is_positive() || inst.lot_size <= 0 {
            return Err("Invalid or duplicate paper instrument specification".into());
        }
    }

    // Clamp Stop timestamp inside exit_date so late ticks never spill into next day 00:00:00 IST.
    let base_stop = last_ts.max(final_t_1512);
    let t_stop = (base_stop + NS_PER_SEC).min(final_day_max_ns).max(base_stop);
    events.push(FastEvent {
        observed_ns: t_stop,
        kind: FastEventKind::Stop,
    });
    if let Some(last_b) = day_boundaries.last_mut() {
        last_b.0 = events.len();
    }

    let prep_sec = (t_prep0.elapsed().as_secs_f64() * 1000.0).round() / 1000.0;
    let t_rep0 = Instant::now();
    let variant_results: Vec<FastChainedVariantResult> =
        if replay_threads <= 1 || req.variants.len() <= 1 {
            let mut out = Vec::with_capacity(req.variants.len());
            for v in &req.variants {
                out.push(run_single_chained_variant_in_memory(
                    policy.clone(),
                    &trade_dates,
                    &day_boundaries,
                    global_start_ns,
                    &instruments,
                    &events,
                    v,
                )?);
            }
            out
        } else {
            let mut results: Vec<Option<Result<FastChainedVariantResult, String>>> =
                (0..req.variants.len()).map(|_| None).collect();
            for wave_start in (0..req.variants.len()).step_by(replay_threads) {
                let wave_end = (wave_start + replay_threads).min(req.variants.len());
                let wave_res: Vec<Result<FastChainedVariantResult, String>> =
                    std::thread::scope(|s| {
                        let mut handles = Vec::with_capacity(wave_end - wave_start);
                        for v in &req.variants[wave_start..wave_end] {
                            let pol_c = policy.clone();
                            let td_ref = &trade_dates;
                            let db_ref = &day_boundaries;
                            let inst_ref = &instruments;
                            let ev_ref = &events;
                            handles.push(s.spawn(move || {
                                run_single_chained_variant_in_memory(
                                    pol_c,
                                    td_ref,
                                    db_ref,
                                    global_start_ns,
                                    inst_ref,
                                    ev_ref,
                                    v,
                                )
                            }));
                        }
                        handles.into_iter().map(|h| h.join().unwrap()).collect()
                    });
                for (offset, r) in wave_res.into_iter().enumerate() {
                    results[wave_start + offset] = Some(r);
                }
            }
            let mut out = Vec::with_capacity(req.variants.len());
            for r in results {
                out.push(r.unwrap()?);
            }
            out
        };
    let replay_wall_sec = (t_rep0.elapsed().as_secs_f64() * 1000.0).round() / 1000.0;

    let entry_date = trade_dates.first().cloned().unwrap_or_default();
    let exit_date = trade_dates.last().cloned().unwrap_or_default();

    Ok(FastFnoChainedAuditResponse {
        trade_dates,
        entry_date,
        exit_date,
        instruments,
        events_total: events.len(),
        quote_coverage_by_day,
        prep_sec,
        replay_wall_sec,
        variants: variant_results,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weekday_and_ist_parts_match_calendar() {
        // 2026-11-30 09:20:55 IST is Monday (weekday 0)
        let ts = ist_ymd_hms_to_ns(2026, 11, 30, 9, 20, 55);
        assert_eq!(ns_to_ist_parts(ts), (2026, 11, 30, 0, 9, 20, 55));
        // 2026-11-29 15:10:00 IST is Sunday (weekday 6)
        let ts_sun = ist_ymd_hms_to_ns(2026, 11, 29, 15, 10, 0);
        assert_eq!(ns_to_ist_parts(ts_sun), (2026, 11, 29, 6, 15, 10, 0));
    }

    #[test]
    fn parse_nifty_option_id_validates_strictly() {
        assert_eq!(
            parse_nifty_option_id("NFO:OPT:NIFTY:2026-12-01:25600:CE", Some("2026-12-01"), Some("CE")),
            Some(("2026-12-01", 25600.0, "CE"))
        );
        assert!(parse_nifty_option_id("NFO:OPT:NIFTY:2026-12-01:25600:PE", Some("2026-12-01"), Some("CE")).is_none());
        assert!(parse_nifty_option_id("NSE:EQ:ICICIBANK", None, None).is_none());
    }

    #[test]
    fn scan_archive_day_blocks_post_asof_nifty_close() {
        let tmp = std::env::temp_dir().join(format!(
            "daytrader-fast-audit-asof-test-{}",
            std::process::id()
        ));
        let day_dir = tmp.join("date=2026-11-25");
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&day_dir).unwrap();
        let ts = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);
        let bar_line = serde_json::json!({
            "event_type": "BarEvent",
            "payload": {
                "instrument_id": "NSE:IDX:NIFTY50",
                "ts_close_ns": ts,
                "close": 25550.0
            }
        })
        .to_string();
        fs::write(day_dir.join("bars_1m.jsonl"), format!("{bar_line}\n")).unwrap();

        let scan_future = scan_archive_day(&day_dir, "2026-11-24", Some(1)).unwrap();
        assert!(
            scan_future.nifty_close.is_none(),
            "post-asof day must never leak nifty_close"
        );
        let scan_valid = scan_archive_day(&day_dir, "2026-11-25", Some(1)).unwrap();
        assert_eq!(scan_valid.nifty_close, Some((ts, 25550.0)));
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn fast_fno_chained_audit_rejects_empty_variants() {
        let req = FastFnoChainedAuditRequest {
            days: vec![
                ChainedDayInput {
                    archive_day_dir: "/nonexistent/date=2026-11-30".into(),
                    trade_date: "2026-11-30".into(),
                },
                ChainedDayInput {
                    archive_day_dir: "/nonexistent/date=2026-12-01".into(),
                    trade_date: "2026-12-01".into(),
                },
            ],
            asof: "2026-12-01".into(),
            engine_sha256: "deadbeef".into(),
            policy: serde_json::json!({}),
            max_workers: Some(1),
            variants: vec![],
            underlying: "NIFTY".into(),
        };
        let err = run_fast_fno_chained_audit(req).unwrap_err();
        assert!(
            err.to_lowercase().contains("variant"),
            "expected variant error, got: {err}"
        );
    }

    #[test]
    fn scan_archive_day_extracts_sensex_calibration_and_spot_close_isolated_from_nifty() {
        let tmp = std::env::temp_dir().join(format!(
            "daytrader-sensex-scan-test-{}",
            std::process::id()
        ));
        let day_dir = tmp.join("date=2026-12-09");
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&day_dir).unwrap();

        let ts_chain = ist_ymd_hms_to_ns(2026, 12, 9, 10, 0, 0);
        let ts_tick = ist_ymd_hms_to_ns(2026, 12, 9, 10, 0, 5);
        let sx_chain = serde_json::json!({
            "event_type": "OptionChainSnapshotEvent",
            "payload": {
                "ts_event_ns": ts_chain,
                "underlying": "SENSEX",
                "expiry": "2026-12-10",
                "spot_price": 84000.0,
                "strikes": [{
                    "strike": 84800.0,
                    "call_id": "BFO:OPT:SENSEX:2026-12-10:84800:CE",
                    "put_id": "BFO:OPT:SENSEX:2026-12-10:84800:PE",
                    "call_ltp": 150.0,
                    "put_ltp": 950.0
                }]
            }
        });
        fs::write(
            day_dir.join("sensex_option_chain-1.jsonl"),
            format!("{sx_chain}\n"),
        )
        .unwrap();

        let sx_spot = serde_json::json!({
            "event_type": "TickEvent",
            "payload": {
                "ts_event_ns": ts_tick,
                "instrument_id": "BSE:IDX:SENSEX",
                "ltp": 84025.5,
                "bid": 0.0,
                "ask": 0.0
            }
        });
        let sx_opt_valid = serde_json::json!({
            "event_type": "TickEvent",
            "payload": {
                "ts_event_ns": ts_tick,
                "instrument_id": "BFO:OPT:SENSEX:2026-12-10:84800:CE",
                "ltp": 150.0,
                "bid": 149.5,
                "ask": 150.5,
                "bid_qty": 20,
                "ask_qty": 20
            }
        });
        let sx_opt_sublot = serde_json::json!({
            "event_type": "TickEvent",
            "payload": {
                "ts_event_ns": ts_tick + 1_000_000,
                "instrument_id": "BFO:OPT:SENSEX:2026-12-10:84800:CE",
                "ltp": 150.0,
                "bid": 149.5,
                "ask": 150.5,
                "bid_qty": 10,
                "ask_qty": 20
            }
        });
        fs::write(
            day_dir.join("ws_ticks-1.jsonl"),
            format!("{sx_spot}\n{sx_opt_valid}\n{sx_opt_sublot}\n"),
        )
        .unwrap();

        let scan = scan_archive_day(&day_dir, "2026-12-09", Some(1)).unwrap();
        assert_eq!(scan.fno.chain_snapshots, 0);
        assert_eq!(scan.fno.valid_option_ticks, 0);
        assert_eq!(scan.sensex_close, Some((ts_tick, 84025.5)));
        let sx = scan.sensex_fno.expect("sensex_fno should be present");
        assert_eq!(sx.chain_snapshots, 1);
        assert_eq!(sx.valid_option_ticks, 1);
        assert_eq!(sx.rejected_option_ticks, 1);
        assert!(sx.minute_quotes.contains_key("WING_800_1400"));

        let _ = fs::remove_dir_all(&tmp);
    }
}
