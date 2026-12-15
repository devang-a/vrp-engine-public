//! Pure-Rust Daily-Bar VRP Iron Condor Study Evaluator (`fno-vrp-v1` & `fno-vrp-v2`).
//!
//! Evaluates open-to-close NIFTY Iron Condor eligibility, strike selection, spread-adjusted
//! scenario economics, exact 2026 Zerodha statutory charges, and intraday tail-risk diagnostics
//! from exchange daily bhavcopy option OHLC bars.
//!
//! Explicitly for offline daily-bar research ONLY — never feed daily-bar scenario prices back
//! as executable live/paper quotes.

use crate::clock::calendar_days_between;
use crate::costs::{compute_leg_charges_with_profile, FeeProfile};
use crate::greeks::black76_greeks;
use crate::instruments::{Exchange, Instrument, OptionRight, Side};
use crate::money::FixedPrice;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const STANDARD_2026_LOT_SIZE: i64 = 65;
pub const NIFTY_FREEZE_QTY: i64 = 1755;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OffsetMode {
    Fixed,
    Pct,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DteBucket {
    All,
    #[serde(rename = "0dte")]
    ZeroDte,
    #[serde(rename = "1to6dte")]
    OneToSixDte,
    Any,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DailyOptionQuote {
    pub strike: f64,
    pub right: OptionRight,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpreadBucketCal {
    pub median_spread_inr: f64,
    pub median_half_spread_bps: f64,
}

fn default_min_vix() -> f64 {
    10.0
}

fn default_require_vix() -> bool {
    true
}

fn default_lot_size() -> i64 {
    STANDARD_2026_LOT_SIZE
}

fn default_freeze_qty() -> i64 {
    NIFTY_FREEZE_QTY
}

fn default_underlying() -> String {
    "NIFTY".to_string()
}

fn default_exchange() -> Exchange {
    Exchange::Nfo
}

fn default_spread_multipliers() -> Vec<f64> {
    vec![0.0, 1.0, 2.0, 3.0]
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DailyCondorSessionRequest {
    pub trade_date: String,
    pub nearest_expiry: String,
    pub open_spot: f64,
    pub close_spot: f64,
    #[serde(default)]
    pub day_high: Option<f64>,
    #[serde(default)]
    pub day_low: Option<f64>,
    #[serde(default)]
    pub open_gap_pct: Option<f64>,
    #[serde(default)]
    pub entry_vix: Option<f64>,
    pub offset_mode: OffsetMode,
    pub offset_value: f64,
    pub wing_width: f64,
    #[serde(default = "default_min_vix")]
    pub min_vix: f64,
    pub max_vix: f64,
    pub max_open_gap_pct: f64,
    pub dte_bucket: DteBucket,
    #[serde(default)]
    pub min_open_credit: Option<f64>,
    #[serde(default = "default_require_vix")]
    pub require_vix: bool,
    #[serde(default = "default_lot_size")]
    pub lot_size: i64,
    #[serde(default = "default_freeze_qty")]
    pub freeze_quantity: i64,
    #[serde(default)]
    pub fee_profile: FeeProfile,
    #[serde(default = "default_underlying")]
    pub underlying: String,
    #[serde(default = "default_exchange")]
    pub exchange: Exchange,
    pub chain: Vec<DailyOptionQuote>,
    #[serde(default)]
    pub spread_cal: BTreeMap<String, SpreadBucketCal>,
    #[serde(default = "default_spread_multipliers")]
    pub spread_multipliers: Vec<f64>,
    #[serde(default)]
    pub include_black76_benchmark: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct CondorStrikes {
    pub lpe: f64,
    pub spe: f64,
    pub sce: f64,
    pub lce: f64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct LegPrices {
    pub sce: f64,
    pub lce: f64,
    pub spe: f64,
    pub lpe: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CondorScenarioResult {
    pub multiplier: f64,
    pub label: String,
    pub entry_prices: LegPrices,
    pub exit_prices: LegPrices,
    pub entry_credit_per_qty: f64,
    pub exit_cost_per_qty: f64,
    pub raw_gross_pre_spread_inr: f64,
    pub gross_pnl_inr: f64,
    pub slippage_drag_inr: f64,
    pub fees_2026_inr: f64,
    pub net_pnl_inr: f64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct Black76Benchmark {
    pub b76_open_credit_per_qty: f64,
    pub b76_close_cost_per_qty: f64,
    pub b76_gross_open_to_close_inr: f64,
    pub credit_pricing_gap_real_minus_b76: f64,
    pub pnl_gap_real_minus_b76_inr: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DailyCondorDiagnostics {
    pub short_strike_breached_intraday: bool,
    pub wing_strike_breached_intraday: bool,
    pub stop_1_5x_credit_hit_proxy: bool,
    pub intraday_peak_adverse_mtm_inr: f64,
    pub intraday_ohlc_worst_bound_inr: f64,
    pub max_defined_loss_inr: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DailyCondorSessionResult {
    pub status: String, // "evaluated" or "skipped"
    pub skip_reason: Option<String>,
    pub trade_date: String,
    pub nearest_expiry: String,
    pub dte: i64,
    pub lot_size: i64,
    pub strikes: Option<CondorStrikes>,
    pub raw_open_credit_per_qty: Option<f64>,
    pub raw_close_cost_per_qty: Option<f64>,
    pub raw_gross_pre_spread_inr: Option<f64>,
    pub diagnostics: Option<DailyCondorDiagnostics>,
    pub black76_benchmark: Option<Black76Benchmark>,
    pub scenarios: Vec<CondorScenarioResult>,
}

/// Moneyness bucket matching `fno_calibration.py::_moneyness_bucket`.
pub fn moneyness_bucket(strike: f64, spot: f64) -> &'static str {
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

/// Resolve short strike offset in points using Python-compatible round-half-to-even (`round_ties_even`).
pub fn resolve_short_offset_pts(
    offset_mode: OffsetMode,
    offset_value: f64,
    open_spot: f64,
) -> Result<f64, String> {
    if !offset_value.is_finite() || offset_value <= 0.0 {
        return Err(format!(
            "offset_value must be finite and > 0 (got {offset_value})"
        ));
    }
    if !open_spot.is_finite() || open_spot <= 0.0 {
        return Err(format!("open_spot must be finite and > 0 (got {open_spot})"));
    }
    match offset_mode {
        OffsetMode::Fixed => Ok(offset_value),
        OffsetMode::Pct => {
            let raw = open_spot * (offset_value / 100.0);
            Ok(((raw / 50.0).round_ties_even() * 50.0).max(50.0))
        }
    }
}

/// Realistic measured half-spread in INR for one option leg crossing.
const MAX_STUDY_PRICE_INR: f64 = 1e9;
const MAX_STUDY_SPREAD_MULT: f64 = 100.0;

pub fn compute_half_spread_inr(
    strike: f64,
    spot: f64,
    price: f64,
    spread_cal: &BTreeMap<String, SpreadBucketCal>,
    multiplier: f64,
) -> Result<f64, String> {
    if !strike.is_finite() || strike <= 0.0 || strike > MAX_STUDY_PRICE_INR
        || !spot.is_finite() || spot <= 0.0 || spot > MAX_STUDY_PRICE_INR
    {
        return Err("strike and spot must be finite and in (0, 1e9]".into());
    }
    if !price.is_finite() || price < 0.0 || price > MAX_STUDY_PRICE_INR {
        return Err(format!("price must be finite and in [0, 1e9] (got {price})"));
    }
    if !multiplier.is_finite() || multiplier < 0.0 || multiplier > MAX_STUDY_SPREAD_MULT {
        return Err(format!(
            "spread multiplier must be finite and in [0, {MAX_STUDY_SPREAD_MULT}] (got {multiplier})"
        ));
    }
    if multiplier == 0.0 {
        return Ok(0.0);
    }
    let bucket = moneyness_bucket(strike, spot);
    let cal = spread_cal
        .get(bucket)
        .ok_or_else(|| format!("missing spread calibration bucket '{bucket}'"))?;
    if !cal.median_spread_inr.is_finite()
        || cal.median_spread_inr < 0.0
        || cal.median_spread_inr > MAX_STUDY_PRICE_INR
        || !cal.median_half_spread_bps.is_finite()
        || cal.median_half_spread_bps < 0.0
        || cal.median_half_spread_bps > 1_000_000.0
    {
        return Err(format!("invalid spread calibration values for '{bucket}'"));
    }
    let base_half = (0.5 * cal.median_spread_inr)
        .max(price * (cal.median_half_spread_bps / 10_000.0))
        .max(0.025);
    let out = base_half * multiplier;
    if !out.is_finite() || out > MAX_STUDY_PRICE_INR {
        return Err(format!("computed half spread overflowed bounds: {out}"));
    }
    Ok(out)
}

fn dte_matches(dte: i64, bucket: DteBucket) -> bool {
    match bucket {
        DteBucket::ZeroDte => dte == 0,
        DteBucket::OneToSixDte => (1..=6).contains(&dte),
        DteBucket::All => (0..=6).contains(&dte),
        DteBucket::Any => dte >= 0,
    }
}

fn format_mult_label(mult: f64) -> String {
    if (mult.fract()).abs() < 1e-9 {
        format!("{}x", mult as i64)
    } else {
        format!("{mult}x")
    }
}

fn strike_key(strike: f64, right: OptionRight) -> (i64, u8) {
    let k = (strike * 100.0).round() as i64;
    let r = match right {
        OptionRight::Ce => 0,
        OptionRight::Pe => 1,
    };
    (k, r)
}

fn skipped_result(req: &DailyCondorSessionRequest, dte: i64, reason: &str) -> DailyCondorSessionResult {
    DailyCondorSessionResult {
        status: "skipped".to_string(),
        skip_reason: Some(reason.to_string()),
        trade_date: req.trade_date.clone(),
        nearest_expiry: req.nearest_expiry.clone(),
        dte,
        lot_size: req.lot_size,
        strikes: None,
        raw_open_credit_per_qty: None,
        raw_close_cost_per_qty: None,
        raw_gross_pre_spread_inr: None,
        diagnostics: None,
        black76_benchmark: None,
        scenarios: Vec::new(),
    }
}

/// Evaluate one daily-bar Iron Condor session across requested spread multipliers.
/// Preserves exact `fno_bhavcopy_v2.py` & `fno_vrp_study.py` rounding, eligibility filters,
/// spread haircuts, intraday High/Low diagnostics, and 2026 Zerodha 8-leg fees.
pub fn eval_daily_condor_session(
    req: &DailyCondorSessionRequest,
) -> Result<DailyCondorSessionResult, String> {
    let dte = calendar_days_between(&req.trade_date, &req.nearest_expiry).ok_or_else(|| {
        format!(
            "invalid trade_date '{}' or nearest_expiry '{}'",
            req.trade_date, req.nearest_expiry
        )
    })?;
    if !req.open_spot.is_finite() || req.open_spot <= 0.0 || req.open_spot > MAX_STUDY_PRICE_INR {
        return Err(format!("open_spot must be finite and in (0, 1e9] (got {})", req.open_spot));
    }
    if !req.close_spot.is_finite() || req.close_spot <= 0.0 || req.close_spot > MAX_STUDY_PRICE_INR {
        return Err(format!(
            "close_spot must be finite and in (0, 1e9] (got {})",
            req.close_spot
        ));
    }
    if !req.wing_width.is_finite() || req.wing_width <= 0.0 || req.wing_width > MAX_STUDY_PRICE_INR {
        return Err(format!(
            "wing_width must be finite and in (0, 1e9] (got {})",
            req.wing_width
        ));
    }
    if !req.min_vix.is_finite() || !req.max_vix.is_finite() || req.min_vix < 0.0 || req.max_vix < req.min_vix {
        return Err("invalid min_vix/max_vix bounds".into());
    }
    if !req.max_open_gap_pct.is_finite() || req.max_open_gap_pct < 0.0 {
        return Err(format!(
            "max_open_gap_pct must be finite and >= 0 (got {})",
            req.max_open_gap_pct
        ));
    }
    if let Some(gap) = req.open_gap_pct {
        if !gap.is_finite() {
            return Err("open_gap_pct must be finite".into());
        }
    }
    if let Some(vix) = req.entry_vix {
        if !vix.is_finite() || vix <= 0.0 {
            return Err(format!("entry_vix must be finite and > 0 (got {vix})"));
        }
    }
    if let Some(mc) = req.min_open_credit {
        if !mc.is_finite() {
            return Err("min_open_credit must be finite".into());
        }
    }
    if let Some(dh) = req.day_high {
        if !dh.is_finite() || dh <= 0.0 {
            return Err("day_high must be finite and > 0".into());
        }
    }
    if let Some(dl) = req.day_low {
        if !dl.is_finite() || dl <= 0.0 {
            return Err("day_low must be finite and > 0".into());
        }
    }
    if req.lot_size <= 0 {
        return Err(format!("lot_size must be > 0 (got {})", req.lot_size));
    }
    if req.freeze_quantity < 0 {
        return Err(format!(
            "freeze_quantity must be >= 0 (got {})",
            req.freeze_quantity
        ));
    }
    if req.spread_multipliers.is_empty() {
        return Err("spread_multipliers cannot be empty".into());
    }
    for &m in &req.spread_multipliers {
        if !m.is_finite() || m < 0.0 || m > MAX_STUDY_SPREAD_MULT {
            return Err(format!(
                "spread multiplier must be finite and in [0, {MAX_STUDY_SPREAD_MULT}] (got {m})"
            ));
        }
    }
    let short_off = resolve_short_offset_pts(req.offset_mode, req.offset_value, req.open_spot)?;

    // Validate all supplied chain rows up front and reject duplicate/colliding (strike, right) keys
    // so input ordering can never silently change selected bars or P&L.
    let mut chain_map: BTreeMap<(i64, u8), DailyOptionQuote> = BTreeMap::new();
    for q in &req.chain {
        if !q.strike.is_finite()
            || q.strike <= 0.0
            || q.strike > MAX_STUDY_PRICE_INR
            || !q.open.is_finite()
            || q.open <= 0.0
            || q.open > MAX_STUDY_PRICE_INR
            || !q.high.is_finite()
            || q.high <= 0.0
            || q.high > MAX_STUDY_PRICE_INR
            || !q.low.is_finite()
            || q.low <= 0.0
            || q.low > MAX_STUDY_PRICE_INR
            || !q.close.is_finite()
            || q.close <= 0.0
            || q.close > MAX_STUDY_PRICE_INR
            || q.high < q.low
        {
            return Err(format!("invalid option quote in chain for strike {}", q.strike));
        }
        let key = strike_key(q.strike, q.right);
        if chain_map.insert(key, *q).is_some() {
            return Err(format!(
                "duplicate or colliding option quote in chain for strike {} {:?}",
                q.strike, q.right
            ));
        }
    }

    // 1. DTE eligibility filter
    if !dte_matches(dte, req.dte_bucket) {
        return Ok(skipped_result(req, dte, "dte_filter"));
    }

    // 2. Causal 09:15 Open gap filter
    if let Some(gap) = req.open_gap_pct {
        if gap.abs() > req.max_open_gap_pct {
            return Ok(skipped_result(req, dte, "gap_filter"));
        }
    }

    // 3. Strictly causal entry VIX filter
    if req.require_vix {
        match req.entry_vix {
            None => return Ok(skipped_result(req, dte, "missing_causal_vix")),
            Some(v) if v < req.min_vix || v > req.max_vix => {
                return Ok(skipped_result(req, dte, "vix_filter"));
            }
            Some(_) => {}
        }
    }

    // 4. Deterministic strike selection matching Python `round(open_spot / 50.0) * 50.0`
    let atm = (req.open_spot / 50.0).round_ties_even() * 50.0;
    let k_sce = atm + short_off;
    let k_lce = k_sce + req.wing_width;
    let k_spe = atm - short_off;
    let k_lpe = k_spe - req.wing_width;
    if !(k_lpe > 0.0 && k_lpe < k_spe && k_spe < k_sce && k_sce < k_lce) {
        return Err("resolved condor strikes are not strictly ordered and positive".into());
    }

    let (Some(&q_sce), Some(&q_lce), Some(&q_spe), Some(&q_lpe)) = (
        chain_map.get(&strike_key(k_sce, OptionRight::Ce)),
        chain_map.get(&strike_key(k_lce, OptionRight::Ce)),
        chain_map.get(&strike_key(k_spe, OptionRight::Pe)),
        chain_map.get(&strike_key(k_lpe, OptionRight::Pe)),
    ) else {
        return Ok(skipped_result(req, dte, "missing_strike_in_bhavcopy"));
    };

    let raw_open_credit = (q_sce.open + q_spe.open) - (q_lce.open + q_lpe.open);
    if let Some(min_credit) = req.min_open_credit {
        if raw_open_credit < min_credit {
            return Ok(skipped_result(req, dte, "min_credit_filter"));
        }
    }

    let lot = req.lot_size as f64;
    let raw_close_cost = (q_sce.close + q_spe.close) - (q_lce.close + q_lpe.close);
    let raw_gross_inr = (raw_open_credit - raw_close_cost) * lot;

    // 5. Intraday tail-risk & breach diagnostics
    let day_high = req.day_high.unwrap_or_else(|| req.open_spot.max(req.close_spot));
    let day_low = req.day_low.unwrap_or_else(|| req.open_spot.min(req.close_spot));
    let short_breach = day_high >= k_sce || day_low <= k_spe;
    let wing_breach = day_high >= k_lce || day_low <= k_lpe;

    let ce_peak_spread = req.wing_width.min((q_sce.high - q_lce.high).max(0.0));
    let pe_peak_spread = req.wing_width.min((q_spe.high - q_lpe.high).max(0.0));
    let worst_peak_spread = ce_peak_spread.max(pe_peak_spread);
    let intraday_peak_mtm_inr = (raw_open_credit - worst_peak_spread) * lot;

    let ce_ohlc_bound = req.wing_width.min((q_sce.high - q_lce.low).max(0.0));
    let pe_ohlc_bound = req.wing_width.min((q_spe.high - q_lpe.low).max(0.0));
    let worst_ohlc_bound = ce_ohlc_bound.max(pe_ohlc_bound);
    let intraday_ohlc_bound_inr = (raw_open_credit - worst_ohlc_bound) * lot;
    let max_defined_loss_inr = -(req.wing_width - raw_open_credit) * lot;
    let stop_1_5x_hit = worst_peak_spread >= 1.5 * raw_open_credit;

    let diagnostics = DailyCondorDiagnostics {
        short_strike_breached_intraday: short_breach,
        wing_strike_breached_intraday: wing_breach,
        stop_1_5x_credit_hit_proxy: stop_1_5x_hit,
        intraday_peak_adverse_mtm_inr: intraday_peak_mtm_inr,
        intraday_ohlc_worst_bound_inr: intraday_ohlc_bound_inr,
        max_defined_loss_inr,
    };

    // 6. Instruments for exact 8-leg 2026 fee accounting via `costs.rs`
    let inst_sce = Instrument::index_option(
        &req.underlying,
        &req.nearest_expiry,
        k_sce,
        OptionRight::Ce,
        req.lot_size,
        req.freeze_quantity,
        req.exchange,
    );
    let inst_lce = Instrument::index_option(
        &req.underlying,
        &req.nearest_expiry,
        k_lce,
        OptionRight::Ce,
        req.lot_size,
        req.freeze_quantity,
        req.exchange,
    );
    let inst_spe = Instrument::index_option(
        &req.underlying,
        &req.nearest_expiry,
        k_spe,
        OptionRight::Pe,
        req.lot_size,
        req.freeze_quantity,
        req.exchange,
    );
    let inst_lpe = Instrument::index_option(
        &req.underlying,
        &req.nearest_expiry,
        k_lpe,
        OptionRight::Pe,
        req.lot_size,
        req.freeze_quantity,
        req.exchange,
    );

    // 7. Spread-adjusted scenarios
    let mut scenarios = Vec::with_capacity(req.spread_multipliers.len());
    for &mult in &req.spread_multipliers {
        let hs_sce_en =
            compute_half_spread_inr(k_sce, req.open_spot, q_sce.open, &req.spread_cal, mult)?;
        let hs_lce_en =
            compute_half_spread_inr(k_lce, req.open_spot, q_lce.open, &req.spread_cal, mult)?;
        let hs_spe_en =
            compute_half_spread_inr(k_spe, req.open_spot, q_spe.open, &req.spread_cal, mult)?;
        let hs_lpe_en =
            compute_half_spread_inr(k_lpe, req.open_spot, q_lpe.open, &req.spread_cal, mult)?;

        let hs_sce_ex =
            compute_half_spread_inr(k_sce, req.close_spot, q_sce.close, &req.spread_cal, mult)?;
        let hs_lce_ex =
            compute_half_spread_inr(k_lce, req.close_spot, q_lce.close, &req.spread_cal, mult)?;
        let hs_spe_ex =
            compute_half_spread_inr(k_spe, req.close_spot, q_spe.close, &req.spread_cal, mult)?;
        let hs_lpe_ex =
            compute_half_spread_inr(k_lpe, req.close_spot, q_lpe.close, &req.spread_cal, mult)?;

        // Entry: SELL shorts (-hs), BUY wings (+hs)
        let f_sce_en = (q_sce.open - hs_sce_en).max(0.05);
        let f_spe_en = (q_spe.open - hs_spe_en).max(0.05);
        let f_lce_en = q_lce.open + hs_lce_en;
        let f_lpe_en = q_lpe.open + hs_lpe_en;

        // Exit: BUY shorts (+hs), SELL wings (-hs)
        let f_sce_ex = q_sce.close + hs_sce_ex;
        let f_spe_ex = q_spe.close + hs_spe_ex;
        let f_lce_ex = (q_lce.close - hs_lce_ex).max(0.05);
        let f_lpe_ex = (q_lpe.close - hs_lpe_ex).max(0.05);

        let entry_credit = (f_sce_en + f_spe_en) - (f_lce_en + f_lpe_en);
        let exit_cost = (f_sce_ex + f_spe_ex) - (f_lce_ex + f_lpe_ex);
        let gross_pnl_inr = (entry_credit - exit_cost) * lot;
        let slippage_drag_inr = raw_gross_inr - gross_pnl_inr;

        let all_leg_prices = [
            f_sce_en, f_spe_en, f_lce_en, f_lpe_en, f_sce_ex, f_spe_ex, f_lce_ex, f_lpe_ex,
        ];
        if all_leg_prices
            .iter()
            .any(|p| !p.is_finite() || *p < 0.0 || *p > MAX_STUDY_PRICE_INR)
            || !entry_credit.is_finite()
            || !exit_cost.is_finite()
            || !gross_pnl_inr.is_finite()
            || !slippage_drag_inr.is_finite()
        {
            return Err(format!(
                "scenario economics overflowed finite bounds at multiplier {mult}"
            ));
        }

        let fee = |inst: &Instrument, side: Side, px: f64| {
            compute_leg_charges_with_profile(
                inst,
                side,
                req.lot_size,
                FixedPrice::from_inr(px),
                0.0,
                req.fee_profile,
            )
            .total()
        };
        let fees_2026_inr = fee(&inst_sce, Side::Sell, f_sce_en)
            + fee(&inst_sce, Side::Buy, f_sce_ex)
            + fee(&inst_spe, Side::Sell, f_spe_en)
            + fee(&inst_spe, Side::Buy, f_spe_ex)
            + fee(&inst_lce, Side::Buy, f_lce_en)
            + fee(&inst_lce, Side::Sell, f_lce_ex)
            + fee(&inst_lpe, Side::Buy, f_lpe_en)
            + fee(&inst_lpe, Side::Sell, f_lpe_ex);
        let net_pnl_inr = gross_pnl_inr - fees_2026_inr;
        if !fees_2026_inr.is_finite() || !net_pnl_inr.is_finite() {
            return Err(format!(
                "non-finite fees or net_pnl at multiplier {mult}"
            ));
        }

        scenarios.push(CondorScenarioResult {
            multiplier: mult,
            label: format_mult_label(mult),
            entry_prices: LegPrices {
                sce: f_sce_en,
                lce: f_lce_en,
                spe: f_spe_en,
                lpe: f_lpe_en,
            },
            exit_prices: LegPrices {
                sce: f_sce_ex,
                lce: f_lce_ex,
                spe: f_spe_ex,
                lpe: f_lpe_ex,
            },
            entry_credit_per_qty: entry_credit,
            exit_cost_per_qty: exit_cost,
            raw_gross_pre_spread_inr: raw_gross_inr,
            gross_pnl_inr,
            slippage_drag_inr,
            fees_2026_inr,
            net_pnl_inr,
        });
    }

    // 8. Optional Black-76 theoretical open-to-close benchmark (`fno_vrp_study.py` parity:
    // round each leg price to 4dp using banker's rounding before leg aggregation).
    let black76_benchmark = if req.include_black76_benchmark {
        let round4_even = |v: f64| (v.max(0.0) * 10_000.0).round_ties_even() / 10_000.0;
        let dte_cal = dte.max(0) as f64;
        let tte_open = ((dte_cal + 0.26) / 365.0).max(0.0007);
        let tte_close = ((dte_cal + 0.01) / 365.0).max(0.0001);
        let iv = req.entry_vix.unwrap_or(14.0) / 100.0;
        let b76_open = round4_even(black76_greeks(req.open_spot, k_sce, tte_open, iv, OptionRight::Ce, 0.065).price)
            + round4_even(black76_greeks(req.open_spot, k_spe, tte_open, iv, OptionRight::Pe, 0.065).price)
            - round4_even(black76_greeks(req.open_spot, k_lce, tte_open, iv, OptionRight::Ce, 0.065).price)
            - round4_even(black76_greeks(req.open_spot, k_lpe, tte_open, iv, OptionRight::Pe, 0.065).price);
        let b76_close = round4_even(black76_greeks(req.close_spot, k_sce, tte_close, iv, OptionRight::Ce, 0.065).price)
            + round4_even(black76_greeks(req.close_spot, k_spe, tte_close, iv, OptionRight::Pe, 0.065).price)
            - round4_even(black76_greeks(req.close_spot, k_lce, tte_close, iv, OptionRight::Ce, 0.065).price)
            - round4_even(black76_greeks(req.close_spot, k_lpe, tte_close, iv, OptionRight::Pe, 0.065).price);
        let b76_gross_inr = (b76_open - b76_close) * lot;
        Some(Black76Benchmark {
            b76_open_credit_per_qty: b76_open,
            b76_close_cost_per_qty: b76_close,
            b76_gross_open_to_close_inr: b76_gross_inr,
            credit_pricing_gap_real_minus_b76: raw_open_credit - b76_open,
            pnl_gap_real_minus_b76_inr: raw_gross_inr - b76_gross_inr,
        })
    } else {
        None
    };

    Ok(DailyCondorSessionResult {
        status: "evaluated".to_string(),
        skip_reason: None,
        trade_date: req.trade_date.clone(),
        nearest_expiry: req.nearest_expiry.clone(),
        dte,
        lot_size: req.lot_size,
        strikes: Some(CondorStrikes {
            lpe: k_lpe,
            spe: k_spe,
            sce: k_sce,
            lce: k_lce,
        }),
        raw_open_credit_per_qty: Some(raw_open_credit),
        raw_close_cost_per_qty: Some(raw_close_cost),
        raw_gross_pre_spread_inr: Some(raw_gross_inr),
        diagnostics: Some(diagnostics),
        black76_benchmark,
        scenarios,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_spread_cal() -> BTreeMap<String, SpreadBucketCal> {
        BTreeMap::from([
            (
                "ATM_0_75".into(),
                SpreadBucketCal {
                    median_spread_inr: 0.175,
                    median_half_spread_bps: 12.15,
                },
            ),
            (
                "NEAR_OTM_100_200".into(),
                SpreadBucketCal {
                    median_spread_inr: 0.175,
                    median_half_spread_bps: 14.67,
                },
            ),
            (
                "WING_250_400".into(),
                SpreadBucketCal {
                    median_spread_inr: 0.35,
                    median_half_spread_bps: 20.47,
                },
            ),
            (
                "FAR_WING_450_PLUS".into(),
                SpreadBucketCal {
                    median_spread_inr: 0.075,
                    median_half_spread_bps: 35.72,
                },
            ),
        ])
    }

    fn sample_req() -> DailyCondorSessionRequest {
        DailyCondorSessionRequest {
            trade_date: "2026-07-28".into(),
            nearest_expiry: "2026-07-28".into(),
            open_spot: 24000.0,
            close_spot: 24010.0,
            day_high: Some(24250.0),
            day_low: Some(23950.0),
            open_gap_pct: Some(0.08),
            entry_vix: Some(14.0),
            offset_mode: OffsetMode::Fixed,
            offset_value: 200.0,
            wing_width: 200.0,
            min_vix: 10.0,
            max_vix: 22.0,
            max_open_gap_pct: 0.50,
            dte_bucket: DteBucket::All,
            min_open_credit: Some(5.0),
            require_vix: true,
            lot_size: 65,
            freeze_quantity: 1755,
            fee_profile: FeeProfile::Zerodha20,
            underlying: "NIFTY".into(),
            exchange: Exchange::Nfo,
            chain: vec![
                DailyOptionQuote {
                    strike: 24200.0,
                    right: OptionRight::Ce,
                    open: 30.0,
                    high: 120.0,
                    low: 5.0,
                    close: 10.0,
                },
                DailyOptionQuote {
                    strike: 24400.0,
                    right: OptionRight::Ce,
                    open: 10.0,
                    high: 40.0,
                    low: 2.0,
                    close: 2.0,
                },
                DailyOptionQuote {
                    strike: 23800.0,
                    right: OptionRight::Pe,
                    open: 28.0,
                    high: 45.0,
                    low: 4.0,
                    close: 8.0,
                },
                DailyOptionQuote {
                    strike: 23600.0,
                    right: OptionRight::Pe,
                    open: 8.0,
                    high: 15.0,
                    low: 1.0,
                    close: 1.0,
                },
            ],
            spread_cal: sample_spread_cal(),
            spread_multipliers: vec![0.0, 1.0, 2.0, 3.0],
            include_black76_benchmark: true,
        }
    }

    #[test]
    fn offset_rounding_matches_python_bankers_ties() {
        assert_eq!(
            resolve_short_offset_pts(OffsetMode::Pct, 1.0, 24800.0).unwrap(),
            250.0
        );
        assert_eq!(
            resolve_short_offset_pts(OffsetMode::Pct, 1.0, 17800.0).unwrap(),
            200.0
        );
        // Tie: 225.0 / 50.0 = 4.5 -> round_ties_even = 4 -> 200.0
        assert_eq!(
            resolve_short_offset_pts(OffsetMode::Pct, 1.0, 22500.0).unwrap(),
            200.0
        );
        // Tie: 275.0 / 50.0 = 5.5 -> round_ties_even = 6 -> 300.0
        assert_eq!(
            resolve_short_offset_pts(OffsetMode::Pct, 1.0, 27500.0).unwrap(),
            300.0
        );
    }

    #[test]
    fn daily_condor_attribution_and_intraday_diagnostics_match_v2_study() {
        let res = eval_daily_condor_session(&sample_req()).unwrap();
        assert_eq!(res.status, "evaluated");
        assert_eq!(res.dte, 0);
        let strikes = res.strikes.unwrap();
        assert_eq!(strikes.lpe, 23600.0);
        assert_eq!(strikes.spe, 23800.0);
        assert_eq!(strikes.sce, 24200.0);
        assert_eq!(strikes.lce, 24400.0);
        assert_eq!(res.scenarios.len(), 4);

        for sc in &res.scenarios {
            assert!(
                ((sc.raw_gross_pre_spread_inr - sc.slippage_drag_inr) - sc.gross_pnl_inr).abs()
                    < 1e-6
            );
            assert!(((sc.gross_pnl_inr - sc.fees_2026_inr) - sc.net_pnl_inr).abs() < 1e-6);
        }
        assert!(res.scenarios[0].net_pnl_inr > res.scenarios[1].net_pnl_inr);
        assert!(res.scenarios[1].net_pnl_inr > res.scenarios[2].net_pnl_inr);
        assert!(res.scenarios[2].net_pnl_inr > res.scenarios[3].net_pnl_inr);

        let diag = res.diagnostics.unwrap();
        assert!(diag.short_strike_breached_intraday);
        assert!(!diag.wing_strike_breached_intraday);
        assert!(diag.intraday_peak_adverse_mtm_inr < 0.0);
        assert!(res.black76_benchmark.is_some());
    }

    #[test]
    fn daily_condor_skip_reasons_and_missing_strikes() {
        let mut req = sample_req();
        req.dte_bucket = DteBucket::OneToSixDte;
        let r = eval_daily_condor_session(&req).unwrap();
        assert_eq!(r.status, "skipped");
        assert_eq!(r.skip_reason.as_deref(), Some("dte_filter"));

        let mut req = sample_req();
        req.open_gap_pct = Some(0.9);
        assert_eq!(
            eval_daily_condor_session(&req).unwrap().skip_reason.as_deref(),
            Some("gap_filter")
        );

        let mut req = sample_req();
        req.entry_vix = None;
        assert_eq!(
            eval_daily_condor_session(&req).unwrap().skip_reason.as_deref(),
            Some("missing_causal_vix")
        );

        let mut req = sample_req();
        req.entry_vix = Some(25.0);
        assert_eq!(
            eval_daily_condor_session(&req).unwrap().skip_reason.as_deref(),
            Some("vix_filter")
        );

        let mut req = sample_req();
        req.chain.pop();
        assert_eq!(
            eval_daily_condor_session(&req).unwrap().skip_reason.as_deref(),
            Some("missing_strike_in_bhavcopy")
        );

        let mut req = sample_req();
        req.min_open_credit = Some(100.0);
        assert_eq!(
            eval_daily_condor_session(&req).unwrap().skip_reason.as_deref(),
            Some("min_credit_filter")
        );
    }

    #[test]
    fn duplicate_or_colliding_chain_quotes_rejected_in_both_orders() {
        let mut req = sample_req();
        let alt = DailyOptionQuote {
            strike: 24200.0,
            right: OptionRight::Ce,
            open: 99.0,
            high: 150.0,
            low: 10.0,
            close: 50.0,
        };
        req.chain.push(alt);
        assert!(eval_daily_condor_session(&req).is_err());

        // Reversed order must also be rejected (never silently pick last row)
        req.chain.reverse();
        assert!(eval_daily_condor_session(&req).is_err());

        // Cent-colliding strikes (24200.001 vs 24200.004 both map to 2420000) rejected in both orders
        let mut req2 = sample_req();
        req2.chain[0].strike = 24200.001;
        let mut colliding = req2.chain[0];
        colliding.strike = 24200.004;
        colliding.open = 45.0;
        req2.chain.push(colliding);
        assert!(eval_daily_condor_session(&req2).is_err());
        req2.chain.reverse();
        assert!(eval_daily_condor_session(&req2).is_err());
    }
}
