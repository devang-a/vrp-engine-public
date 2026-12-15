//! Defined-Risk NIFTY Intraday Volatility Risk Premium (VRP) Iron Condor Strategy
//! for the ₹1,00,000 `index_fno` paper book.
//!
//! Safety & Execution Invariants:
//! - Strictly paper-only via `TradingKernel` + `RiskEngine` + `ExecutionEngine`.
//! - Causal VRP & regime filter: enters only when live ATM IV (or causal India VIX)
//!   exceeds trailing realized volatility by `min_vrp_vol_pts`, opening gap & early range
//!   are within bounds, and all 4 option legs pass bid/ask spread, depth, and freshness gates.
//! - BUY-before-SELL entry: submits 4-leg `BasketIntentCommand`; OMS fills BOTH protective
//!   BUY wings strictly before releasing short SELL legs. On wing timeout or partial failure,
//!   aborts cleanly and unwinds any filled wing with zero naked short exposure.
//! - SHORT-cover-before-BUY-release exit: profit target, credit stop-loss, spot-shock stop,
//!   and time exit (`exit_hms`, ahead of `15:12 IST` hard flatten) ALWAYS cover short legs
//!   to 0 qty strictly BEFORE releasing protective BUY wings, with active re-pricing chase
//!   if quotes run past resting exit limits.

use crate::cache::StateCache;
use crate::clock::{
    calendar_days_between, ist_ymd_hms_to_ns, ns_to_ist_date, ns_to_ist_hms, parse_ymd, SimClock,
    NS_PER_SEC,
};
use crate::events::{
    BasketIntentCommand, FillEvent, OptionChainSnapshotEvent, OrderIntentCommand, TickEvent,
};
use crate::instruments::{OptionRight, Segment, Side};
use crate::money::{FixedPrice, RoundDir};
use crate::orders::OrderType;
use crate::strategy::{Strategy, StrategyCommand};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

fn default_stop_loss_confirm_ticks() -> u32 {
    1
}

fn default_smart_pricing_step_sec() -> i64 {
    5
}

fn default_smart_pricing_max_steps() -> u32 {
    2
}

fn default_risk_multiplier() -> f64 {
    1.0
}

fn is_false(value: &bool) -> bool {
    !value
}

fn strike_step_for_underlying(underlying: &str) -> f64 {
    match underlying.trim().to_ascii_uppercase().as_str() {
        "SENSEX" | "BANKNIFTY" | "BANKEX" => 100.0,
        _ => 50.0,
    }
}

fn spot_instrument_id_for_underlying(underlying: &str) -> &'static str {
    match underlying.trim().to_ascii_uppercase().as_str() {
        "SENSEX" => "BSE:IDX:SENSEX",
        "BANKNIFTY" => "NSE:IDX:BANKNIFTY",
        _ => "NSE:IDX:NIFTY50",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NiftyVrpConfig {
    pub underlying: String,
    pub lots: i64,
    pub short_offset_points: f64,
    pub wing_width_points: f64,
    pub entry_start_hms: String,
    pub entry_cutoff_hms: String,
    pub exit_hms: String,
    pub min_vrp_vol_pts: f64,
    pub min_atm_iv_pct: f64,
    pub max_atm_iv_pct: f64,
    pub max_open_gap_pct: f64,
    pub max_early_range_pct: f64,
    pub prior_close_spot: Option<f64>,
    pub trailing_rv_pct: Option<f64>,
    /// Project remaining session variance at the trailing rate instead of extrapolating the open.
    #[serde(default, skip_serializing_if = "is_false")]
    pub project_remaining_variance: bool,
    pub india_vix_pct: Option<f64>,
    pub min_net_credit_inr_per_qty: f64,
    pub max_leg_spread_bps: f64,
    pub min_leg_depth_qty: i64,
    pub max_quote_age_sec: f64,
    pub profit_target_pct_of_credit: f64,
    pub stop_loss_mult_of_credit: f64,
    pub max_spot_move_stop_pct: f64,
    pub wing_fill_timeout_sec: i64,
    pub allow_reentry: bool,
    /// Optional spot-scaled short-strike offset in % (e.g. `0.8` -> rounded to 50-pt NIFTY strike).
    /// When `None`, uses fixed `short_offset_points`.
    #[serde(default)]
    pub short_offset_pct: Option<f64>,
    /// Optional minimum calendar DTE allowed for entry (e.g. `Some(1)` restricts entries to >= 1-DTE).
    #[serde(default)]
    pub min_dte_calendar_days: Option<i64>,
    /// Optional maximum calendar DTE allowed for entry (e.g. `Some(0)` restricts entries strictly to 0-DTE expiry day).
    #[serde(default)]
    pub max_dte_calendar_days: Option<i64>,
    /// Allow defined-risk NRML overnight carry across entry day (`today < expiry`), deferring `TIME_EXIT` to expiry day (`today >= expiry`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_overnight_carry: bool,
    /// Option Alpha-style Bid-Ask Guard: suspends non-emergency credit stops & peak-MTM updates during wide/stale quote flickers.
    #[serde(default)]
    pub enable_bid_ask_guard: bool,
    /// Consecutive clean quote timestamps required before firing non-emergency `CREDIT_STOP_LOSS` (default 1 = immediate).
    #[serde(default = "default_stop_loss_confirm_ticks")]
    pub stop_loss_confirm_ticks: u32,
    /// SmartStops profit-activation threshold as fraction of entry credit (e.g. `Some(0.35)` = +35% profit arms trailing stop).
    #[serde(default)]
    pub trailing_profit_activate_pct: Option<f64>,
    /// SmartStops trailing pullback fraction of entry credit from peak MTM (e.g. `Some(0.12)` = exit on 12%-of-credit pullback).
    #[serde(default)]
    pub trailing_profit_pullback_pct: Option<f64>,
    /// Option Alpha-style SmartPricing limit-walking ladder starting near mid-price for calm entries & profit/time exits.
    #[serde(default)]
    pub smart_pricing_enabled: bool,
    /// Seconds to wait at each SmartPricing limit step before walking closer to natural quote.
    #[serde(default = "default_smart_pricing_step_sec")]
    pub smart_pricing_step_sec: i64,
    /// Maximum timed steps before SmartPricing escalates to standard marketable LIMIT collar.
    #[serde(default = "default_smart_pricing_max_steps")]
    pub smart_pricing_max_steps: u32,
    /// Offline pre-market macro/event gate (monotonic tighten-only: when true, skips new VRP entries cleanly).
    #[serde(default)]
    pub blocked_by_macro_event: bool,
    /// Audit label describing why `blocked_by_macro_event` was set.
    #[serde(default)]
    pub macro_event_reason: Option<String>,
    /// Monotonic pre-market risk scaling in `[0.0, 1.0]` applied before integer lot flooring.
    #[serde(default = "default_risk_multiplier")]
    pub risk_multiplier: f64,
    /// Optional absolute rupee cap on combined Iron Condor stop-loss (aligns high-credit multi-DTE
    /// stop-losses with the book's per-trade & daily risk budget without altering low-credit 0-DTE stops).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_stop_loss_inr: Option<f64>,
    /// Optional emergency overnight gap-breach spot stop (%) on carried next-day sessions
    /// (e.g. `Some(1.5)` for an overnight-carry config). Once fresh Day-2 quotes arrive across all
    /// active legs (or fail-closed at `09:16:00 IST`), triggers `OVERNIGHT_GAP_BREACH_STOP`
    /// unconditionally — bypassing `BidAskGuard`, `stop_loss_confirm_ticks`, and `SmartPricing`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overnight_gap_stop_pct: Option<f64>,
}

impl Default for NiftyVrpConfig {
    fn default() -> Self {
        Self {
            underlying: "NIFTY".into(),
            lots: 1,
            short_offset_points: 200.0,
            wing_width_points: 200.0,
            entry_start_hms: "09:30:00".into(),
            entry_cutoff_hms: "11:30:00".into(),
            exit_hms: "15:05:00".into(),
            min_vrp_vol_pts: 2.0,
            min_atm_iv_pct: 10.0,
            max_atm_iv_pct: 25.0,
            max_open_gap_pct: 1.25,
            max_early_range_pct: 0.85,
            prior_close_spot: None,
            trailing_rv_pct: None,
            project_remaining_variance: false,
            india_vix_pct: None,
            min_net_credit_inr_per_qty: 12.0,
            max_leg_spread_bps: 250.0,
            min_leg_depth_qty: 65,
            max_quote_age_sec: 10.0,
            profit_target_pct_of_credit: 0.45,
            stop_loss_mult_of_credit: 1.50,
            max_spot_move_stop_pct: 1.25,
            wing_fill_timeout_sec: 15,
            allow_reentry: false,
            short_offset_pct: None,
            min_dte_calendar_days: None,
            max_dte_calendar_days: None,
            allow_overnight_carry: false,
            enable_bid_ask_guard: false,
            stop_loss_confirm_ticks: default_stop_loss_confirm_ticks(),
            trailing_profit_activate_pct: None,
            trailing_profit_pullback_pct: None,
            smart_pricing_enabled: false,
            smart_pricing_step_sec: default_smart_pricing_step_sec(),
            smart_pricing_max_steps: default_smart_pricing_max_steps(),
            blocked_by_macro_event: false,
            macro_event_reason: None,
            risk_multiplier: default_risk_multiplier(),
            max_stop_loss_inr: None,
            overnight_gap_stop_pct: None,
        }
    }
}

/// Apply the shared preregistered `v3-smart` / `v4-kotak-smart` VRP + execution rules
/// (`0.8%` short offset, `250` wings, `BidAskGuard`, `SmartStops`, `SmartPricing`).
fn apply_smart_vrp_defaults(cfg: &mut NiftyVrpConfig) {
    cfg.short_offset_points = 200.0;
    cfg.wing_width_points = 250.0;
    cfg.short_offset_pct = Some(0.8);
    cfg.max_atm_iv_pct = 22.0;
    cfg.max_open_gap_pct = 0.50;
    cfg.min_net_credit_inr_per_qty = 5.0;
    cfg.enable_bid_ask_guard = true;
    cfg.stop_loss_confirm_ticks = 3;
    cfg.profit_target_pct_of_credit = 0.75;
    cfg.trailing_profit_activate_pct = Some(0.35);
    cfg.trailing_profit_pullback_pct = Some(0.12);
    cfg.smart_pricing_enabled = true;
    cfg.smart_pricing_step_sec = 5;
    cfg.smart_pricing_max_steps = 2;
    cfg.wing_fill_timeout_sec = 25;
}

/// Build a canonical public NIFTY VRP Iron Condor baseline preset.
///
/// Public baseline presets (proprietary production presets are omitted from this showcase):
/// - `v1`: All-DTE control baseline
/// - `v2`: 0-DTE intraday benchmark
/// - `v3-smart`: 0-DTE with smart execution guards
/// - `v4-kotak-smart`: All-DTE with smart execution guards
pub fn build_vrp_preset(
    preset: &str,
    prior_close_spot: Option<f64>,
    trailing_rv_pct: Option<f64>,
    india_vix_pct: Option<f64>,
    blocked_by_macro_event: bool,
    risk_multiplier: f64,
) -> Result<NiftyVrpConfig, String> {
    if !risk_multiplier.is_finite() || !(0.0..=1.0).contains(&risk_multiplier) {
        return Err(format!(
            "risk_multiplier must be finite and in 0.0..=1.0 (got {risk_multiplier})"
        ));
    }
    if let Some(spot) = prior_close_spot {
        if !spot.is_finite() || spot <= 0.0 {
            return Err(format!(
                "prior_close_spot must be finite and > 0 (got {spot})"
            ));
        }
    }
    if let Some(rv) = trailing_rv_pct {
        if !rv.is_finite() || rv < 0.0 {
            return Err(format!(
                "trailing_rv_pct must be finite and >= 0 (got {rv})"
            ));
        }
    }
    if let Some(vix) = india_vix_pct {
        if !vix.is_finite() || vix <= 0.0 {
            return Err(format!(
                "india_vix_pct must be finite and > 0 (got {vix})"
            ));
        }
    }

    let mut cfg = NiftyVrpConfig {
        prior_close_spot,
        trailing_rv_pct,
        india_vix_pct,
        blocked_by_macro_event,
        risk_multiplier,
        max_stop_loss_inr: Some(2400.0),
        ..NiftyVrpConfig::default()
    };

    match preset {
        "v1" => Ok(cfg),
        "v2" => {
            cfg.short_offset_points = 200.0;
            cfg.wing_width_points = 250.0;
            cfg.short_offset_pct = Some(0.8);
            cfg.max_dte_calendar_days = Some(0);
            cfg.max_atm_iv_pct = 22.0;
            cfg.max_open_gap_pct = 0.50;
            cfg.min_net_credit_inr_per_qty = 5.0;
            Ok(cfg)
        }
        "v3-smart" => {
            apply_smart_vrp_defaults(&mut cfg);
            cfg.max_dte_calendar_days = Some(0);
            Ok(cfg)
        }
        "v4-kotak-smart" => {
            apply_smart_vrp_defaults(&mut cfg);
            cfg.max_dte_calendar_days = None;
            cfg.project_remaining_variance = true;
            Ok(cfg)
        }
        other => Err(format!(
            "Unknown VRP preset '{other}' (expected one of: v1, v2, v3-smart, v4-kotak-smart)"
        )),
    }
}

#[derive(Debug, Clone)]
struct CondorLegs {
    short_ce: String,
    long_ce: String,
    short_pe: String,
    long_pe: String,
    short_ce_strike: f64,
    short_pe_strike: f64,
    qty: i64,
}

impl CondorLegs {
    fn all_ids(&self) -> [&str; 4] {
        [
            &self.short_ce,
            &self.long_ce,
            &self.short_pe,
            &self.long_pe,
        ]
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CondorPhase {
    Idle,
    Entering {
        basket_id: String,
        submitted_ns: i64,
    },
    Active {
        entry_credit_per_qty: i64, // scaled FixedPrice units
    },
    ExitingShorts {
        reason: String,
    },
    ExitingWings {
        reason: String,
    },
    Aborting {
        reason: String,
    },
    Done,
}

pub struct NiftyVrpIronCondorStrategy {
    id: String,
    cfg: NiftyVrpConfig,
    phase: CondorPhase,
    legs: Option<CondorLegs>,
    entry_date: Option<String>,
    entry_expiry: Option<String>,
    attempts: u32,
    open_spot: Option<f64>,
    session_high_spot: Option<f64>,
    session_low_spot: Option<f64>,
    latest_spot: Option<f64>,
    latest_spot_ts_ns: Option<i64>,
    latest_india_vix_pct: Option<f64>,
    entry_spot: Option<f64>,
    spot_samples: Vec<(i64, f64)>,
    last_skip_reason: Option<String>,
    skip_reason_counts: BTreeMap<String, u64>,
    last_exit_reason: Option<String>,
    fill_vwap_num: BTreeMap<String, f64>,
    fill_vwap_qty: BTreeMap<String, i64>,
    sl_breach_streak: u32,
    last_sl_eval_ts_ns: Option<i64>,
    peak_mtm_inr: f64,
    smart_entry_shorts_submitted: bool,
    smart_phase_b_est_credit: Option<f64>,
    smart_walk_steps: BTreeMap<String, u32>,
    smart_walk_attempt_ts: BTreeMap<String, i64>,
}

impl NiftyVrpIronCondorStrategy {
    pub fn new(cfg: NiftyVrpConfig) -> Self {
        Self {
            id: "nifty_vrp_iron_condor_v1".into(),
            cfg,
            phase: CondorPhase::Idle,
            legs: None,
            entry_date: None,
            entry_expiry: None,
            attempts: 0,
            open_spot: None,
            session_high_spot: None,
            session_low_spot: None,
            latest_spot: None,
            latest_spot_ts_ns: None,
            latest_india_vix_pct: None,
            entry_spot: None,
            spot_samples: Vec::new(),
            last_skip_reason: None,
            skip_reason_counts: BTreeMap::new(),
            last_exit_reason: None,
            fill_vwap_num: BTreeMap::new(),
            fill_vwap_qty: BTreeMap::new(),
            sl_breach_streak: 0,
            last_sl_eval_ts_ns: None,
            peak_mtm_inr: 0.0,
            smart_entry_shorts_submitted: false,
            smart_phase_b_est_credit: None,
            smart_walk_steps: BTreeMap::new(),
            smart_walk_attempt_ts: BTreeMap::new(),
        }
    }

    pub fn last_skip_reason(&self) -> Option<&str> {
        self.last_skip_reason.as_deref()
    }

    pub fn last_exit_reason(&self) -> Option<&str> {
        self.last_exit_reason.as_deref()
    }

    pub fn skip_reason_counts(&self) -> &BTreeMap<String, u64> {
        &self.skip_reason_counts
    }

    fn record_skip(&mut self, reason: impl Into<String>) {
        let full = reason.into();
        let head = full
            .split(['(', ':'])
            .next()
            .unwrap_or(full.as_str())
            .trim();
        let code = if head.is_empty() { "UNKNOWN" } else { head }.to_string();
        *self.skip_reason_counts.entry(code).or_insert(0) += 1;
        self.last_skip_reason = Some(full);
    }

    fn effective_condor_stop_loss_inr(&self, credit_inr: f64) -> f64 {
        let raw = (credit_inr * self.cfg.stop_loss_mult_of_credit).max(0.0);
        match self.cfg.max_stop_loss_inr {
            Some(cap) if cap.is_finite() && cap > 0.0 => raw.min(cap),
            _ => raw,
        }
    }

    fn per_leg_stop_offset_inr(&self, est_credit_per_qty: f64, qty: i64) -> f64 {
        let q = qty.max(1) as f64;
        let condor_stop_inr = self.effective_condor_stop_loss_inr(est_credit_per_qty * q);
        ((condor_stop_inr * 0.5) / q).max(0.10)
    }

    fn update_india_vix(&mut self, ts_ns: i64, vix_pct: f64) {
        if !vix_pct.is_finite() || vix_pct <= 0.0 {
            return;
        }
        let hms = ns_to_ist_hms(ts_ns);
        if hms.as_str() < "09:15:00" || hms.as_str() > "15:30:00" {
            return;
        }
        self.latest_india_vix_pct = Some(vix_pct);
    }

    fn normalize_iv_pct(iv: f64) -> f64 {
        if !iv.is_finite() || iv <= 0.0 {
            0.0
        } else if iv <= 2.0 {
            iv * 100.0
        } else {
            iv
        }
    }

    fn update_spot(&mut self, ts_ns: i64, spot: f64) {
        if !spot.is_finite() || spot <= 0.0 {
            return;
        }
        let hms = ns_to_ist_hms(ts_ns);
        if hms.as_str() < "09:15:00" || hms.as_str() > "15:30:00" {
            return;
        }
        if self.open_spot.is_none() {
            self.open_spot = Some(spot);
        }
        self.session_high_spot = Some(
            self.session_high_spot
                .map(|h| h.max(spot))
                .unwrap_or(spot),
        );
        self.session_low_spot = Some(
            self.session_low_spot
                .map(|l| l.min(spot))
                .unwrap_or(spot),
        );
        self.latest_spot = Some(spot);
        self.latest_spot_ts_ns = Some(ts_ns);
        let should_push = self
            .spot_samples
            .last()
            .map(|(t, _)| ts_ns - *t >= 60 * NS_PER_SEC)
            .unwrap_or(true);
        if should_push {
            self.spot_samples.push((ts_ns, spot));
        }
    }

    /// Causal annualized intraday realized volatility (%) from observed >=1m spot samples so far.
    fn causal_intraday_rv_pct(&self) -> Option<f64> {
        if self.spot_samples.len() < 5 {
            return None;
        }
        let mut sum_sq = 0.0;
        let mut n = 0usize;
        let mut total_dt_min = 0.0;
        for w in self.spot_samples.windows(2) {
            let dt_min = ((w[1].0 - w[0].0) as f64) / (60.0 * NS_PER_SEC as f64);
            if dt_min > 0.0 && w[0].1 > 0.0 && w[1].1 > 0.0 {
                let r = (w[1].1 / w[0].1).ln();
                sum_sq += r * r;
                total_dt_min += dt_min;
                n += 1;
            }
        }
        if n < 4 || total_dt_min <= 0.0 {
            return None;
        }
        // Scale observed variance to 375 NSE minutes/day and 252 trading days/year
        let daily_var = sum_sq * (375.0 / total_dt_min);
        Some((daily_var * 252.0).sqrt() * 100.0)
    }

    fn reference_rv_pct(&self, date: &str, as_of_ns: i64) -> Option<f64> {
        if !self.cfg.project_remaining_variance {
            return match (self.cfg.trailing_rv_pct, self.causal_intraday_rv_pct()) {
                (Some(trailing), Some(intraday)) => Some(trailing.max(intraday)),
                (trailing, intraday) => trailing.or(intraday),
            };
        }

        const SESSION_MINUTES: f64 = 375.0;
        const NS_PER_MINUTE: i64 = 60 * NS_PER_SEC;
        const MAX_SAMPLE_GAP_NS: i64 = 3 * NS_PER_MINUTE;
        let (year, month, day) = parse_ymd(date)?;
        let open_ns = ist_ymd_hms_to_ns(year, month, day, 9, 15, 0);
        let close_ns = ist_ymd_hms_to_ns(year, month, day, 15, 30, 0);
        let start = self.spot_samples.partition_point(|(ts, _)| *ts < open_ns);
        let end = self.spot_samples.partition_point(|(ts, _)| *ts <= as_of_ns.min(close_ns));
        let samples = self.spot_samples.get(start..end)?;
        if samples.len() < 5 {
            return None;
        }
        let cutoff_ns = as_of_ns.min(close_ns);
        // Fail closed on opening blackout (> 3 min after 09:15), trailing blackout (> 3 min before as_of),
        // or non-monotonic / internal coverage blackouts (> 3 min gap).
        if samples.first()?.0 - open_ns > MAX_SAMPLE_GAP_NS
            || cutoff_ns - samples.last()?.0 > MAX_SAMPLE_GAP_NS
        {
            return None;
        }
        for pair in samples.windows(2) {
            let dt = pair[1].0 - pair[0].0;
            if dt <= 0 || dt > MAX_SAMPLE_GAP_NS {
                return None;
            }
        }
        let elapsed_minutes = (samples.last()?.0 - samples.first()?.0) as f64 / NS_PER_MINUTE as f64;
        if !elapsed_minutes.is_finite() || elapsed_minutes <= 0.0 {
            return None;
        }
        let observed_annual_variance = samples
            .windows(2)
            .map(|pair| (pair[1].1 / pair[0].1).ln().powi(2))
            .sum::<f64>()
            * 252.0
            * 100.0_f64.powi(2);
        if !observed_annual_variance.is_finite() || observed_annual_variance < 0.0 {
            return None;
        }
        let Some(trailing) = self.cfg.trailing_rv_pct else {
            let est = (observed_annual_variance * SESSION_MINUTES / elapsed_minutes).sqrt();
            return est.is_finite().then_some(est);
        };

        // Keep all measured variance. Use the prior rate for the unmeasured part of a
        // full session, and keep trailing volatility as a floor on quiet openings.
        if !trailing.is_finite() || trailing < 0.0 {
            return None;
        }
        let unmeasured_fraction = (1.0 - elapsed_minutes / SESSION_MINUTES).clamp(0.0, 1.0);
        let projected = observed_annual_variance
            .sqrt()
            .hypot(unmeasured_fraction.sqrt() * trailing);
        let result = projected.max(trailing);
        result.is_finite().then_some(result)
    }

    fn validate_leg_quote(
        &self,
        leg_id: &str,
        now_ns: i64,
        cache: &StateCache,
        is_protective_wing: bool,
    ) -> Result<(f64, f64), String> {
        let Some(tick) = cache.latest_ticks.get(leg_id) else {
            return Err(format!("MISSING_TICK:{leg_id}"));
        };
        let age_ns = now_ns - tick.ts_event_ns;
        let max_age_ns = (self.cfg.max_quote_age_sec * NS_PER_SEC as f64) as i64;
        if age_ns < 0 || age_ns > max_age_ns {
            return Err(format!("STALE_QUOTE:{leg_id}"));
        }
        if !tick.bid.is_positive() || !tick.ask.is_positive() || tick.bid >= tick.ask {
            return Err(format!("INVALID_OR_CROSSED_QUOTE:{leg_id}"));
        }
        if tick.bid_qty < self.cfg.min_leg_depth_qty || tick.ask_qty < self.cfg.min_leg_depth_qty {
            return Err(format!("INSUFFICIENT_DEPTH:{leg_id}"));
        }
        let bid = tick.bid.to_inr();
        let ask = tick.ask.to_inr();
        let spread_inr = ask - bid;
        let half_bps = (spread_inr / (ask + bid)) * 10_000.0;
        // Allow <= ₹1.00 absolute spread ONLY on low-priced OTM protective long wings
        // (where 1-3 ticks can exceed 250 bps), never on short legs.
        let wing_abs_exception = is_protective_wing && spread_inr <= 1.0;
        if half_bps > self.cfg.max_leg_spread_bps && !wing_abs_exception {
            return Err(format!("WIDE_SPREAD:{leg_id}({half_bps:.1}bps,inr={spread_inr:.2})"));
        }
        Ok((bid, ask))
    }

    fn order_smart_step(tag: &str) -> u32 {
        tag.rsplit_once(":STEP")
            .and_then(|(_, rest)| rest.split(':').next())
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(0)
    }

    fn filled_avg_price(&self, cache: &StateCache, id: &str) -> f64 {
        let p = cache.position("index_fno", id);
        if p.avg_entry_price.is_positive() {
            p.avg_entry_price.to_inr()
        } else {
            let q = self.fill_vwap_qty.get(id).copied().unwrap_or(0);
            if q > 0 {
                self.fill_vwap_num.get(id).copied().unwrap_or(0.0) / (q as f64)
            } else {
                0.0
            }
        }
    }

    fn leg_pos_qty(cache: &StateCache, iid: &str) -> i64 {
        cache.position("index_fno", iid).net_qty
    }

    fn all_legs_flat(&self, cache: &StateCache) -> bool {
        let Some(ref legs) = self.legs else {
            return true;
        };
        legs.all_ids().iter().all(|id| Self::leg_pos_qty(cache, id) == 0)
    }

    fn shorts_flat(&self, cache: &StateCache) -> bool {
        let Some(ref legs) = self.legs else {
            return true;
        };
        Self::leg_pos_qty(cache, &legs.short_ce) == 0
            && Self::leg_pos_qty(cache, &legs.short_pe) == 0
    }

    fn all_four_filled(&self, cache: &StateCache) -> bool {
        let Some(ref legs) = self.legs else {
            return false;
        };
        Self::leg_pos_qty(cache, &legs.long_ce) == legs.qty
            && Self::leg_pos_qty(cache, &legs.long_pe) == legs.qty
            && Self::leg_pos_qty(cache, &legs.short_ce) == -legs.qty
            && Self::leg_pos_qty(cache, &legs.short_pe) == -legs.qty
    }

    fn compute_entry_credit_per_qty(&self, cache: &StateCache) -> f64 {
        let Some(ref legs) = self.legs else {
            return 0.0;
        };
        (self.filled_avg_price(cache, &legs.short_ce) + self.filled_avg_price(cache, &legs.short_pe))
            - (self.filled_avg_price(cache, &legs.long_ce) + self.filled_avg_price(cache, &legs.long_pe))
    }

    /// Conservative live MTM P&L (INR, gross before fees) using live executable quotes
    /// (ask to cover shorts, bid to sell longs) with fallback to `cache.mark_price`.
    fn condor_mtm_pnl_inr(&self, cache: &StateCache) -> f64 {
        let Some(ref legs) = self.legs else {
            return 0.0;
        };
        let mut total = 0.0;
        for iid in legs.all_ids() {
            let pos = cache.position("index_fno", iid);
            if pos.net_qty == 0 {
                continue;
            }
            let mark = if let Some(t) = cache.latest_ticks.get(iid) {
                if pos.net_qty < 0 && t.ask.is_positive() {
                    t.ask
                } else if pos.net_qty > 0 && t.bid.is_positive() {
                    t.bid
                } else {
                    cache.mark_price(iid)
                }
            } else {
                cache.mark_price(iid)
            };
            if mark.is_positive() {
                total += pos.unrealized_pnl(mark);
            }
        }
        total
    }

    fn has_active_reduce_order(&self, cache: &StateCache, iid: &str, side: Side) -> bool {
        cache
            .active_orders(Some("index_fno"))
            .iter()
            .any(|o| o.reduce_only && o.instrument_id == iid && o.side == side)
    }

    fn is_calm_exit_reason(reason: &str) -> bool {
        matches!(
            reason,
            "PROFIT_TARGET" | "SMART_TRAILING_PROFIT_STOP" | "TIME_EXIT"
        )
    }

    fn active_legs_spread_healthy(&self, now_ns: i64, cache: &StateCache) -> bool {
        let Some(ref legs) = self.legs else {
            return true;
        };
        [
            (&legs.short_ce, false),
            (&legs.long_ce, true),
            (&legs.short_pe, false),
            (&legs.long_pe, true),
        ]
        .iter()
        .all(|(id, is_wing)| {
            if Self::leg_pos_qty(cache, id) == 0 {
                return true;
            }
            self.validate_leg_quote(id, now_ns, cache, *is_wing).is_ok()
        })
    }

    /// Stop-loss quote health check that prevents a stale or zero-bid far-OTM protective long wing
    /// on the unthreatened side from blocking `CREDIT_STOP_LOSS` when short legs are live and
    /// executable. Never used for `PROFIT_TARGET` or `SMART_TRAILING_PROFIT_STOP`.
    ///
    /// Returns `Some(max_validated_ts_ns)` strictly over the validated open legs (open short legs
    /// plus any threatened long wings) so ticks on an ignored unthreatened far-OTM wing can NEVER
    /// advance the `stop_loss_confirm_ticks` streak. Returns `None` if any required leg is unhealthy.
    ///
    /// Rules:
    /// - Every open short leg MUST have a fresh, non-crossed executable ask with sufficient depth
    ///   (and regular-session today timestamp on carried next-day sessions). Cheap unthreatened
    ///   short legs (`ask < ₹15.0`) permit `<= ₹1.00` absolute spread (matching `wing_abs_exception`)
    ///   so normal 1-3 tick spreads on ₹0.45-₹1.50 options never stall stop-loss; wide broken quotes
    ///   (e.g. `0.05/10.00`) remain rejected.
    /// - A long wing MUST ALSO pass full `validate_leg_quote` (and today-freshness if carried)
    ///   whenever its side is active/threatened (matching short ask >= ₹15.0 or matching short flat).
    /// - Only a long wing whose matching short is cheap/far-OTM (`ask < ₹15.0`) may be stale/zero-bid.
    fn active_short_legs_stop_loss_healthy(
        &self,
        now_ns: i64,
        today: &str,
        is_carried_next_day: bool,
        cache: &StateCache,
    ) -> Option<i64> {
        let legs = self.legs.as_ref()?;
        let max_age_ns = (self.cfg.max_quote_age_sec * NS_PER_SEC as f64) as i64;
        let mut max_validated_ts: Option<i64> = None;
        for (short_id, long_id) in [(&legs.short_ce, &legs.long_ce), (&legs.short_pe, &legs.long_pe)] {
            let short_qty = Self::leg_pos_qty(cache, short_id);
            let long_qty = Self::leg_pos_qty(cache, long_id);
            let mut side_threatened = short_qty == 0;
            if short_qty < 0 {
                let tick = cache.latest_ticks.get(short_id)?;
                if is_carried_next_day && !Self::is_regular_session_tick_today(tick.ts_event_ns, today) {
                    return None;
                }
                let age_ns = now_ns - tick.ts_event_ns;
                if age_ns < 0 || age_ns > max_age_ns {
                    return None;
                }
                if tick.bid.0 < 0 || !tick.ask.is_positive() || tick.bid >= tick.ask {
                    return None;
                }
                if tick.ask_qty < self.cfg.min_leg_depth_qty {
                    return None;
                }
                let ask = tick.ask.to_inr();
                if tick.bid.is_positive() {
                    let bid = tick.bid.to_inr();
                    let spread_inr = ask - bid;
                    let half_bps = (spread_inr / (ask + bid)) * 10_000.0;
                    let cheap_short_abs_ok = ask < 15.0 && spread_inr <= 1.0;
                    if !(half_bps <= self.cfg.max_leg_spread_bps) && !cheap_short_abs_ok {
                        return None;
                    }
                } else if ask > 1.0 {
                    return None;
                }
                max_validated_ts = Some(
                    max_validated_ts
                        .map(|m| m.max(tick.ts_event_ns))
                        .unwrap_or(tick.ts_event_ns),
                );
                side_threatened = ask >= 15.0;
            }
            if long_qty > 0 && side_threatened {
                if self.validate_leg_quote(long_id, now_ns, cache, true).is_err() {
                    return None;
                }
                let ltick = cache.latest_ticks.get(long_id)?;
                if is_carried_next_day && !Self::is_regular_session_tick_today(ltick.ts_event_ns, today) {
                    return None;
                }
                max_validated_ts = Some(
                    max_validated_ts
                        .map(|m| m.max(ltick.ts_event_ns))
                        .unwrap_or(ltick.ts_event_ns),
                );
            }
        }
        max_validated_ts
    }

    fn is_carried_next_day(&self, today: &str) -> bool {
        self.cfg.allow_overnight_carry
            && self
                .entry_date
                .as_deref()
                .map(|ed| today > ed)
                .unwrap_or(false)
    }

    fn latest_spot_is_today(&self, today: &str) -> bool {
        self.latest_spot_ts_ns
            .map(|ts| ns_to_ist_date(ts) == today)
            .unwrap_or(false)
    }

    fn is_regular_session_tick_today(ts_ns: i64, today: &str) -> bool {
        ns_to_ist_date(ts_ns) == today && ns_to_ist_hms(ts_ns).as_str() >= "09:15:00"
    }

    /// True when every currently open condor leg has received at least one regular-session
    /// (`>= 09:15:00 IST`) valid quote on `today`.
    /// Short legs (which must be covered first) require a non-crossed executable ask with depth
    /// (allowing zero-bid deep-OTM shorts since covering crosses `ask`); far-OTM long wings accept
    /// a positive LTP or bid/ask quote.
    fn all_active_legs_fresh_today(&self, today: &str, cache: &StateCache) -> bool {
        let Some(ref legs) = self.legs else {
            return true;
        };
        legs.all_ids().iter().all(|id| {
            let qty = Self::leg_pos_qty(cache, id);
            if qty == 0 {
                return true;
            }
            cache.latest_ticks.get(*id).is_some_and(|t| {
                if !Self::is_regular_session_tick_today(t.ts_event_ns, today) {
                    return false;
                }
                if qty < 0 {
                    t.bid.0 >= 0
                        && t.ask.is_positive()
                        && t.bid < t.ask
                        && t.ask_qty >= self.cfg.min_leg_depth_qty
                } else {
                    t.ltp.is_positive() || (t.bid.is_positive() && t.ask.is_positive())
                }
            })
        })
    }

    /// Relaxed executable-quote check for real overnight gap breaches into short strikes when
    /// `09:15-09:16` opening spreads temporarily widen past `max_leg_spread_bps` (`250 bps`).
    /// Still rejects stale, crossed, zero-depth, or absurdly wide garbage quotes on short legs.
    /// Allows zero-bid deep-OTM short asks (`ask <= ₹15`) and, after `09:16:00`, allows an
    /// already-today-ticked non-breached far-OTM short leg to exceed `max_quote_age_sec` while
    /// requiring fresh quotes on the breached short leg.
    fn active_legs_emergency_gap_executable(
        &self,
        now_ns: i64,
        today: &str,
        hms: &str,
        cache: &StateCache,
    ) -> bool {
        let Some(ref legs) = self.legs else {
            return true;
        };
        let max_age_ns = (self.cfg.max_quote_age_sec * NS_PER_SEC as f64) as i64;
        let breached_ce = self
            .latest_spot
            .is_some_and(|ls| ls >= legs.short_ce_strike);
        let breached_pe = self
            .latest_spot
            .is_some_and(|ls| ls <= legs.short_pe_strike);
        for id in legs.all_ids() {
            let qty = Self::leg_pos_qty(cache, id);
            if qty == 0 {
                continue;
            }
            let Some(tick) = cache.latest_ticks.get(id) else {
                return false;
            };
            let is_today = Self::is_regular_session_tick_today(tick.ts_event_ns, today);
            if hms < "09:16:00" && !is_today {
                return false;
            }
            if qty < 0 {
                let is_breached_side = (id == legs.short_ce && breached_ce)
                    || (id == legs.short_pe && breached_pe);
                let age_ns = now_ns - tick.ts_event_ns;
                if age_ns < 0 {
                    return false;
                }
                if age_ns > max_age_ns && (hms < "09:16:00" || is_breached_side || !is_today) {
                    return false;
                }
                if tick.bid.0 < 0 || !tick.ask.is_positive() || tick.bid >= tick.ask {
                    return false;
                }
                if tick.ask_qty < self.cfg.min_leg_depth_qty {
                    return false;
                }
                let ask = tick.ask.to_inr();
                if tick.bid.is_positive() {
                    let bid = tick.bid.to_inr();
                    let spread_inr = ask - bid;
                    let half_bps = (spread_inr / (ask + bid)) * 10_000.0;
                    // Allow real widened opening gap spreads (up to 2500 bps or <= ₹15) while
                    // still ignoring broken/phantom quote spikes.
                    if half_bps > 2500.0 && spread_inr > 15.0 {
                        return false;
                    }
                } else if ask > 15.0 {
                    return false;
                }
            } else if hms < "09:16:00"
                && !(tick.ltp.is_positive() || (tick.bid.is_positive() && tick.ask.is_positive()))
            {
                return false;
            }
        }
        true
    }

    fn max_active_leg_tick_ts(&self, cache: &StateCache) -> Option<i64> {
        let legs = self.legs.as_ref()?;
        legs.all_ids()
            .iter()
            .filter(|id| Self::leg_pos_qty(cache, id) != 0)
            .filter_map(|id| cache.latest_ticks.get(*id).map(|t| t.ts_event_ns))
            .max()
    }

    /// Compute a tick-rounded SmartPricing limit price walking from mid toward natural across `smart_pricing_max_steps`.
    /// Clamps inside 2.5% of natural quote so `RiskEngine`'s 3.0% fat-finger collar never rejects valid mid-prices.
    /// Escalates to `FixedPrice::ZERO` (standard marketable collar) once `step >= smart_pricing_max_steps`.
    fn smart_limit_price(&self, iid: &str, side: Side, step: u32, cache: &StateCache) -> FixedPrice {
        if !self.cfg.smart_pricing_enabled {
            return FixedPrice::ZERO;
        }
        let steps_total = self.cfg.smart_pricing_max_steps.max(1);
        if step >= steps_total {
            return FixedPrice::ZERO;
        }
        let Some(tick) = cache.latest_ticks.get(iid) else {
            return FixedPrice::ZERO;
        };
        let Some(inst) = cache.instruments.get(iid) else {
            return FixedPrice::ZERO;
        };
        if !tick.bid.is_positive() || !tick.ask.is_positive() || tick.bid >= tick.ask {
            return FixedPrice::ZERO;
        }
        let bid = tick.bid.to_inr();
        let ask = tick.ask.to_inr();
        let mid = 0.5 * (bid + ask);
        let alpha = (step as f64) / (steps_total as f64);
        let raw = match side {
            Side::Buy => (mid + alpha * (ask - mid)).max(ask * 0.975).min(ask),
            Side::Sell => (mid - alpha * (mid - bid)).min(bid * 1.025).max(bid),
        };
        let dir = match side {
            Side::Buy => RoundDir::Up,
            Side::Sell => RoundDir::Down,
        };
        let rounded = FixedPrice::from_inr(raw).round_to_tick(inst.tick_size, dir);
        FixedPrice(rounded.0.clamp(tick.bid.0, tick.ask.0))
    }

    fn walk_smart_pricing_orders(
        &mut self,
        clock: &SimClock,
        cache: &StateCache,
        reduce_only_filter: bool,
        tag_prefix: &str,
    ) -> Vec<StrategyCommand> {
        if !self.cfg.smart_pricing_enabled {
            return vec![];
        }
        let now = clock.now_ns();
        let step_ns = self.cfg.smart_pricing_step_sec.max(1) * NS_PER_SEC;
        let steps_total = self.cfg.smart_pricing_max_steps.max(1);
        let mut cmds = Vec::new();
        for ord in cache.active_orders(Some("index_fno")) {
            if ord.strategy_id != self.id
                || ord.reduce_only != reduce_only_filter
                || ord.is_emergency_flatten
                || ord.basket_id.is_some()
            {
                continue;
            }
            let ack_ts = match ord.state {
                crate::orders::OrderState::Submitted { ts_ns, .. }
                | crate::orders::OrderState::PartiallyFilled { ts_ns, .. } => ts_ns,
                _ => continue,
            };
            // Sync step strictly from the actually accepted order in cache (never blindly overshoot on rejection).
            let cur_step = Self::order_smart_step(&ord.tag);
            self.smart_walk_steps
                .insert(ord.instrument_id.clone(), cur_step);
            if now - ack_ts < step_ns || ord.remaining_qty() <= 0 {
                continue;
            }
            if cur_step >= steps_total {
                continue;
            }
            if self.smart_walk_attempt_ts.get(&ord.client_order_id).copied() == Some(now) {
                continue;
            }
            let next_step = cur_step + 1;
            let new_px = self.smart_limit_price(&ord.instrument_id, ord.side, next_step, cache);
            let sl = if !ord.reduce_only && ord.side == Side::Sell {
                let est_credit = self
                    .smart_phase_b_est_credit
                    .unwrap_or(self.cfg.min_net_credit_inr_per_qty)
                    .max(self.cfg.min_net_credit_inr_per_qty)
                    .max(1.0);
                let per_leg_stop = self.per_leg_stop_offset_inr(est_credit, ord.qty);
                let ref_px = if new_px.is_positive() {
                    new_px.to_inr()
                } else {
                    cache
                        .latest_ticks
                        .get(&ord.instrument_id)
                        .map(|t| t.bid.to_inr())
                        .unwrap_or(0.0)
                };
                if ref_px > 0.0 {
                    Some(FixedPrice::from_inr(ref_px + per_leg_stop))
                } else {
                    None
                }
            } else {
                None
            };
            if ord.reduce_only {
                self.smart_walk_steps
                    .insert(ord.instrument_id.clone(), next_step);
            }
            self.smart_walk_attempt_ts
                .insert(ord.client_order_id.clone(), now);
            cmds.push(StrategyCommand::Cancel {
                client_order_id: ord.client_order_id.clone(),
                reason: format!("SMART_PRICING_STEP_{next_step}"),
            });
            cmds.push(StrategyCommand::Order(OrderIntentCommand {
                ts_ns: now,
                strategy_id: self.id.clone(),
                instrument_id: ord.instrument_id.clone(),
                side: ord.side,
                qty: ord.remaining_qty(),
                order_type: OrderType::Limit,
                limit_price: new_px,
                trigger_price: None,
                stop_loss_price: sl,
                reduce_only: ord.reduce_only,
                has_protective_hedge: !ord.reduce_only && ord.side == Side::Sell,
                is_emergency_flatten: false,
                basket_id: None,
                tag: format!("{tag_prefix}:STEP{next_step}"),
            }));
        }
        cmds
    }

    /// Re-price any resting strategy reduce-only order that the market has moved past
    /// after its broker latency window (`>= 400ms`), so stop-loss / abort exits fill promptly.
    /// When SmartPricing is active on calm exits, waits until SmartPricing finishes walking.
    fn chase_stale_strategy_exits(
        &self,
        clock: &SimClock,
        cache: &StateCache,
        reason: &str,
    ) -> Vec<StrategyCommand> {
        let now = clock.now_ns();
        let min_age_ns = 400 * crate::clock::NS_PER_MS;
        let smart_calm = self.cfg.smart_pricing_enabled && Self::is_calm_exit_reason(reason);
        let steps_total = self.cfg.smart_pricing_max_steps.max(1);
        let mut cmds = Vec::new();
        for ord in cache.active_orders(Some("index_fno")) {
            if ord.strategy_id != self.id || !ord.reduce_only || ord.is_emergency_flatten {
                continue;
            }
            if smart_calm {
                let cur_step = Self::order_smart_step(&ord.tag);
                if cur_step < steps_total {
                    continue;
                }
            }
            let ack_ts = match ord.state {
                crate::orders::OrderState::Submitted { ts_ns, .. }
                | crate::orders::OrderState::PartiallyFilled { ts_ns, .. } => ts_ns,
                _ => continue,
            };
            if now - ack_ts < min_age_ns {
                continue;
            }
            let Some(tick) = cache.latest_ticks.get(&ord.instrument_id) else {
                continue;
            };
            let missed = match ord.side {
                Side::Buy => tick.ask.is_positive() && tick.ask > ord.limit_price,
                Side::Sell => tick.bid.is_positive() && tick.bid < ord.limit_price,
            };
            if missed {
                cmds.push(StrategyCommand::Cancel {
                    client_order_id: ord.client_order_id.clone(),
                    reason: "VRP_EXIT_CHASE_REPRICE".into(),
                });
                cmds.push(StrategyCommand::Order(OrderIntentCommand {
                    ts_ns: now,
                    strategy_id: self.id.clone(),
                    instrument_id: ord.instrument_id.clone(),
                    side: ord.side,
                    qty: ord.remaining_qty(),
                    order_type: OrderType::Limit,
                    limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                    reduce_only: true,
                    has_protective_hedge: false,
                    is_emergency_flatten: false,
                    basket_id: None,
                    tag: if ord.tag.ends_with(":REPRICE") {
                        ord.tag.clone()
                    } else {
                        format!("{}:REPRICE", ord.tag)
                    },
                }));
            }
        }
        cmds
    }

    fn has_active_entry_order(&self, cache: &StateCache, iid: &str, side: Side) -> bool {
        cache
            .active_orders(Some("index_fno"))
            .iter()
            .any(|o| {
                o.strategy_id == self.id
                    && !o.reduce_only
                    && o.instrument_id == iid
                    && o.side == side
            })
    }

    /// Submit ONLY short-cover orders (Side::Buy) first; never touch protective BUY wings yet.
    fn submit_short_covers(&self, reason: &str, clock: &SimClock, cache: &StateCache) -> Vec<StrategyCommand> {
        let Some(ref legs) = self.legs else {
            return vec![];
        };
        let use_smart = self.cfg.smart_pricing_enabled && Self::is_calm_exit_reason(reason);
        let mut cmds = Vec::new();
        for sid in [&legs.short_ce, &legs.short_pe] {
            let qty = Self::leg_pos_qty(cache, sid);
            if qty < 0 && !self.has_active_reduce_order(cache, sid, Side::Buy) {
                let step = if use_smart {
                    self.smart_walk_steps.get(sid).copied().unwrap_or(0)
                } else {
                    0
                };
                let limit_price = if use_smart {
                    self.smart_limit_price(sid, Side::Buy, step, cache)
                } else {
                    FixedPrice::ZERO
                };
                let tag = if use_smart && step > 0 {
                    format!("VRP_SMART_COVER:STEP{step}")
                } else {
                    format!("VRP_COVER_SHORT:{reason}")
                };
                cmds.push(StrategyCommand::Order(OrderIntentCommand {
                    ts_ns: clock.now_ns(),
                    strategy_id: self.id.clone(),
                    instrument_id: sid.clone(),
                    side: Side::Buy,
                    qty: qty.abs(),
                    order_type: OrderType::Limit,
                    limit_price,
                    trigger_price: None,
                    stop_loss_price: None,
                    reduce_only: true,
                    has_protective_hedge: false,
                    is_emergency_flatten: false,
                    basket_id: None,
                    tag,
                }));
            }
        }
        cmds
    }

    /// Submit protective BUY-wing close orders (Side::Sell) ONLY when all short legs are 100% flat.
    fn submit_wing_releases(&self, reason: &str, clock: &SimClock, cache: &StateCache) -> Vec<StrategyCommand> {
        if !self.shorts_flat(cache) {
            return vec![];
        }
        let Some(ref legs) = self.legs else {
            return vec![];
        };
        let use_smart = self.cfg.smart_pricing_enabled && Self::is_calm_exit_reason(reason);
        let mut cmds = Vec::new();
        for lid in [&legs.long_ce, &legs.long_pe] {
            let qty = Self::leg_pos_qty(cache, lid);
            if qty > 0 && !self.has_active_reduce_order(cache, lid, Side::Sell) {
                let step = if use_smart {
                    self.smart_walk_steps.get(lid).copied().unwrap_or(0)
                } else {
                    0
                };
                let limit_price = if use_smart {
                    self.smart_limit_price(lid, Side::Sell, step, cache)
                } else {
                    FixedPrice::ZERO
                };
                let tag = if use_smart && step > 0 {
                    format!("VRP_SMART_RELEASE:STEP{step}")
                } else {
                    format!("VRP_RELEASE_WING:{reason}")
                };
                cmds.push(StrategyCommand::Order(OrderIntentCommand {
                    ts_ns: clock.now_ns(),
                    strategy_id: self.id.clone(),
                    instrument_id: lid.clone(),
                    side: Side::Sell,
                    qty,
                    order_type: OrderType::Limit,
                    limit_price,
                    trigger_price: None,
                    stop_loss_price: None,
                    reduce_only: true,
                    has_protective_hedge: false,
                    is_emergency_flatten: false,
                    basket_id: None,
                    tag,
                }));
            }
        }
        cmds
    }

    fn cancel_all_entry_orders(&self, reason: &str, cache: &StateCache) -> Vec<StrategyCommand> {
        cache
            .active_orders(Some("index_fno"))
            .into_iter()
            .filter(|o| o.strategy_id == self.id && !o.reduce_only)
            .map(|o| StrategyCommand::Cancel {
                client_order_id: o.client_order_id,
                reason: reason.to_string(),
            })
            .collect()
    }

    fn manage_open_lifecycle(&mut self, clock: &SimClock, cache: &StateCache) -> Vec<StrategyCommand> {
        let now = clock.now_ns();
        let hms = clock.hms_ist();

        match self.phase.clone() {
            CondorPhase::Idle | CondorPhase::Done => vec![],
            CondorPhase::Entering {
                basket_id: _,
                submitted_ns,
            } => {
                if self.all_four_filled(cache) {
                    let credit = self.compute_entry_credit_per_qty(cache);
                    self.sl_breach_streak = 0;
                    self.last_sl_eval_ts_ns = None;
                    self.peak_mtm_inr = 0.0;
                    self.smart_phase_b_est_credit = None;
                    self.smart_walk_steps.clear();
                    self.smart_walk_attempt_ts.clear();
                    self.phase = CondorPhase::Active {
                        entry_credit_per_qty: FixedPrice::from_inr(credit.max(0.05)).0,
                    };
                    return vec![];
                }

                let effective_timeout_sec = if self.cfg.smart_pricing_enabled {
                    self.cfg.wing_fill_timeout_sec.max(1)
                        + 2 * (self.cfg.smart_pricing_max_steps as i64)
                            * self.cfg.smart_pricing_step_sec.max(1)
                } else {
                    self.cfg.wing_fill_timeout_sec
                };
                let timed_out = now - submitted_ns >= effective_timeout_sec * NS_PER_SEC;
                let today = clock.date_ist();
                let past_cutoff = if self.cfg.allow_overnight_carry
                    && self
                        .entry_expiry
                        .as_deref()
                        .map(|exp| today.as_str() < exp)
                        .unwrap_or(false)
                {
                    // Allow entries initiated up to `entry_cutoff_hms` a bounded
                    // completion runway up to 15:09:30 (strictly ahead of 15:10:00 SEBI cutoff).
                    hms.as_str() >= self.cfg.entry_cutoff_hms.as_str().max("15:09:30")
                } else {
                    hms >= self.cfg.exit_hms
                };
                if timed_out || past_cutoff {
                    let reason = if timed_out {
                        "WING_FILL_TIMEOUT_ABORT"
                    } else {
                        "EXIT_CUTOFF_ABORT"
                    };
                    self.last_exit_reason = Some(reason.into());
                    self.smart_phase_b_est_credit = None;
                    self.smart_walk_steps.clear();
                    self.smart_walk_attempt_ts.clear();
                    self.phase = CondorPhase::Aborting {
                        reason: reason.into(),
                    };
                    let mut cmds = self.cancel_all_entry_orders(reason, cache);
                    if !self.shorts_flat(cache) {
                        cmds.extend(self.submit_short_covers(reason, clock, cache));
                    } else {
                        cmds.extend(self.submit_wing_releases(reason, clock, cache));
                    }
                    if self.all_legs_flat(cache) && cmds.is_empty() {
                        self.phase = CondorPhase::Done;
                    }
                    return cmds;
                }

                // When SmartPricing is enabled, entry runs in 2 strict phases without OMS PendingBasket:
                // Phase A: Fill BOTH protective BUY wings first -> Phase B: Recheck live executable credit
                // using actual filled wing prices and live short bids before releasing 2 short SELL legs.
                if self.cfg.smart_pricing_enabled {
                    if let Some(ref legs) = self.legs.clone() {
                        let lce_filled = Self::leg_pos_qty(cache, &legs.long_ce) == legs.qty;
                        let lpe_filled = Self::leg_pos_qty(cache, &legs.long_pe) == legs.qty;
                        let wings_filled = lce_filled && lpe_filled;
                        if !self.smart_entry_shorts_submitted {
                            let lce_live =
                                lce_filled || self.has_active_entry_order(cache, &legs.long_ce, Side::Buy);
                            let lpe_live =
                                lpe_filled || self.has_active_entry_order(cache, &legs.long_pe, Side::Buy);
                            if !lce_live || !lpe_live {
                                let reason = "SMART_PHASE_A_SIBLING_REJECTED_ABORT";
                                self.last_exit_reason = Some(reason.into());
                                self.smart_phase_b_est_credit = None;
                                self.smart_walk_steps.clear();
                                self.smart_walk_attempt_ts.clear();
                                self.phase = CondorPhase::Aborting {
                                    reason: reason.into(),
                                };
                                let mut cmds = self.cancel_all_entry_orders(reason, cache);
                                cmds.extend(self.submit_wing_releases(reason, clock, cache));
                                if self.all_legs_flat(cache) && cmds.is_empty() {
                                    self.phase = CondorPhase::Done;
                                }
                                return cmds;
                            }
                        } else {
                            let sce_filled = Self::leg_pos_qty(cache, &legs.short_ce) == -legs.qty;
                            let spe_filled = Self::leg_pos_qty(cache, &legs.short_pe) == -legs.qty;
                            let sce_live =
                                sce_filled || self.has_active_entry_order(cache, &legs.short_ce, Side::Sell);
                            let spe_live =
                                spe_filled || self.has_active_entry_order(cache, &legs.short_pe, Side::Sell);
                            if !sce_live || !spe_live {
                                let reason = "SMART_PHASE_B_SIBLING_REJECTED_ABORT";
                                self.last_exit_reason = Some(reason.into());
                                self.smart_phase_b_est_credit = None;
                                self.smart_walk_steps.clear();
                                self.smart_walk_attempt_ts.clear();
                                self.phase = CondorPhase::Aborting {
                                    reason: reason.into(),
                                };
                                let mut cmds = self.cancel_all_entry_orders(reason, cache);
                                if !self.shorts_flat(cache) {
                                    cmds.extend(self.submit_short_covers(reason, clock, cache));
                                } else {
                                    cmds.extend(self.submit_wing_releases(reason, clock, cache));
                                }
                                if self.all_legs_flat(cache) && cmds.is_empty() {
                                    self.phase = CondorPhase::Done;
                                }
                                return cmds;
                            }
                        }
                        if wings_filled && !self.smart_entry_shorts_submitted {
                            let sce_q = self.validate_leg_quote(&legs.short_ce, now, cache, false);
                            let spe_q = self.validate_leg_quote(&legs.short_pe, now, cache, false);
                            let (sce_bid, spe_bid) = match (sce_q, spe_q) {
                                (Ok((cb, _)), Ok((pb, _))) => (cb, pb),
                                _ => {
                                    let reason = "SMART_PHASE_B_SHORT_QUOTE_ABORT";
                                    self.last_exit_reason = Some(reason.into());
                                    self.smart_phase_b_est_credit = None;
                                    self.smart_walk_steps.clear();
                                    self.smart_walk_attempt_ts.clear();
                                    self.phase = CondorPhase::Aborting {
                                        reason: reason.into(),
                                    };
                                    let mut cmds = self.cancel_all_entry_orders(reason, cache);
                                    cmds.extend(self.submit_wing_releases(reason, clock, cache));
                                    if self.all_legs_flat(cache) && cmds.is_empty() {
                                        self.phase = CondorPhase::Done;
                                    }
                                    return cmds;
                                }
                            };
                            let lce_paid = self.filled_avg_price(cache, &legs.long_ce);
                            let lpe_paid = self.filled_avg_price(cache, &legs.long_pe);
                            let live_credit = (sce_bid + spe_bid) - (lce_paid + lpe_paid);
                            if live_credit < self.cfg.min_net_credit_inr_per_qty {
                                let reason = "SMART_PHASE_B_INSUFFICIENT_CREDIT_ABORT";
                                self.last_exit_reason = Some(reason.into());
                                self.smart_phase_b_est_credit = None;
                                self.smart_walk_steps.clear();
                                self.smart_walk_attempt_ts.clear();
                                self.phase = CondorPhase::Aborting {
                                    reason: reason.into(),
                                };
                                let mut cmds = self.cancel_all_entry_orders(reason, cache);
                                cmds.extend(self.submit_wing_releases(reason, clock, cache));
                                if self.all_legs_flat(cache) && cmds.is_empty() {
                                    self.phase = CondorPhase::Done;
                                }
                                return cmds;
                            }

                            self.smart_entry_shorts_submitted = true;
                            self.smart_walk_steps.remove(&legs.short_ce);
                            self.smart_walk_steps.remove(&legs.short_pe);
                            let est_credit = live_credit
                                .max(self.cfg.min_net_credit_inr_per_qty)
                                .max(1.0);
                            self.smart_phase_b_est_credit = Some(est_credit);
                            let per_leg_stop = self.per_leg_stop_offset_inr(est_credit, legs.qty);
                            let mk_short = |iid: String, tag: &str| {
                                let lim = self.smart_limit_price(&iid, Side::Sell, 0, cache);
                                let ref_px = if lim.is_positive() {
                                    lim.to_inr()
                                } else {
                                    cache
                                        .latest_ticks
                                        .get(&iid)
                                        .map(|t| t.bid.to_inr())
                                        .unwrap_or(0.0)
                                };
                                let sl = if ref_px > 0.0 {
                                    Some(FixedPrice::from_inr(ref_px + per_leg_stop))
                                } else {
                                    None
                                };
                                OrderIntentCommand {
                                    ts_ns: now,
                                    strategy_id: self.id.clone(),
                                    instrument_id: iid,
                                    side: Side::Sell,
                                    qty: legs.qty,
                                    order_type: OrderType::Limit,
                                    limit_price: lim,
                                    trigger_price: None,
                                    stop_loss_price: sl,
                                    reduce_only: false,
                                    has_protective_hedge: true,
                                    is_emergency_flatten: false,
                                    basket_id: None,
                                    tag: tag.into(),
                                }
                            };
                            return vec![
                                StrategyCommand::Order(mk_short(
                                    legs.short_ce.clone(),
                                    "IC_SMART_SHORT_SELL_CE",
                                )),
                                StrategyCommand::Order(mk_short(
                                    legs.short_pe.clone(),
                                    "IC_SMART_SHORT_SELL_PE",
                                )),
                            ];
                        }
                    }
                    let walk_cmds = self.walk_smart_pricing_orders(
                        clock,
                        cache,
                        false,
                        "IC_SMART_ENTRY",
                    );
                    if !walk_cmds.is_empty() {
                        return walk_cmds;
                    }
                }

                let active_entries = cache
                    .active_orders(Some("index_fno"))
                    .into_iter()
                    .filter(|o| o.strategy_id == self.id && !o.reduce_only)
                    .count();
                // If no active entry orders left while incomplete -> ABORT cleanly!
                if active_entries == 0 {
                    let reason = "ENTRY_REJECTED_OR_INCOMPLETE_ABORT";
                    self.last_exit_reason = Some(reason.into());
                    self.smart_phase_b_est_credit = None;
                    self.smart_walk_steps.clear();
                    self.smart_walk_attempt_ts.clear();
                    self.phase = CondorPhase::Aborting {
                        reason: reason.into(),
                    };
                    let mut cmds = self.cancel_all_entry_orders(reason, cache);
                    if !self.shorts_flat(cache) {
                        cmds.extend(self.submit_short_covers(reason, clock, cache));
                    } else {
                        cmds.extend(self.submit_wing_releases(reason, clock, cache));
                    }
                    if self.all_legs_flat(cache) && cmds.is_empty() {
                        self.phase = CondorPhase::Done;
                    }
                    return cmds;
                }
                vec![]
            }
            CondorPhase::Active {
                entry_credit_per_qty,
            } => {
                if self.all_legs_flat(cache) {
                    self.phase = CondorPhase::Done;
                    return vec![];
                }
                let Some(ref legs) = self.legs else {
                    return vec![];
                };
                let today = clock.date_ist();
                let is_carried_next_day = self.is_carried_next_day(&today);

                // TIME_EXIT, OVERNIGHT_GAP_BREACH_STOP, and SPOT_SHOCK_STOP are strictly unconditional
                // (never delayed by BidAskGuard or SmartPricing).
                // When `allow_overnight_carry` is enabled (defined-risk NRML 1-DTE carry), defer
                // `TIME_EXIT` until expiry day (`today >= entry_expiry`), still enforcing stops on every tick.
                let time_exit_due = if self.cfg.allow_overnight_carry {
                    self.entry_expiry
                        .as_deref()
                        .map(|exp| today.as_str() >= exp)
                        .unwrap_or(true)
                        && hms >= self.cfg.exit_hms
                } else {
                    hms >= self.cfg.exit_hms
                };

                // On a carried next-day open (`< 09:16:00 IST`), wait cleanly for fresh Day-2
                // quotes across ALL active legs so staggered opening ticks never trigger phantom
                // mixed-day MTM stops or stale Day-1 exit limits. Fails closed at `09:16:00 IST`
                // (60s ahead of `RiskEngine`'s `09:17:00` opening-mark grace cutoff).
                if !time_exit_due
                    && is_carried_next_day
                    && hms.as_str() < "09:16:00"
                    && !self.all_active_legs_fresh_today(&today, cache)
                {
                    return vec![];
                }

                let credit_inr = FixedPrice(entry_credit_per_qty).to_inr() * (legs.qty as f64);
                let mtm_inr = self.condor_mtm_pnl_inr(cache);

                let spot_move_pct = match (self.entry_spot, self.latest_spot) {
                    (Some(es), Some(ls)) if es > 0.0 => Some(((ls - es).abs() / es) * 100.0),
                    _ => None,
                };
                let spot_stop = spot_move_pct
                    .map(|pct| pct >= self.cfg.max_spot_move_stop_pct)
                    .unwrap_or(false);
                let overnight_gap_breach = is_carried_next_day
                    && self.latest_spot_is_today(&today)
                    && self.cfg.overnight_gap_stop_pct.is_some_and(|lim| {
                        lim.is_finite()
                            && lim > 0.0
                            && spot_move_pct.is_some_and(|pct| pct >= lim)
                    });
                let spot_breached_short = is_carried_next_day
                    && self.latest_spot_is_today(&today)
                    && self
                        .latest_spot
                        .is_some_and(|ls| ls >= legs.short_ce_strike || ls <= legs.short_pe_strike);

                let mut trigger = if time_exit_due {
                    Some("TIME_EXIT")
                } else if overnight_gap_breach {
                    Some("OVERNIGHT_GAP_BREACH_STOP")
                } else if spot_stop {
                    Some("SPOT_SHOCK_STOP")
                } else {
                    None
                };

                if trigger.is_none() {
                    let quotes_healthy = !self.cfg.enable_bid_ask_guard
                        || self.active_legs_spread_healthy(now, cache);
                    if quotes_healthy {
                        self.peak_mtm_inr = self.peak_mtm_inr.max(mtm_inr);

                        if credit_inr > 0.0
                            && self.cfg.profit_target_pct_of_credit > 0.0
                            && self.cfg.profit_target_pct_of_credit < 1.0
                            && mtm_inr >= credit_inr * self.cfg.profit_target_pct_of_credit
                        {
                            trigger = Some("PROFIT_TARGET");
                        } else if let (Some(act), Some(pb)) = (
                            self.cfg.trailing_profit_activate_pct,
                            self.cfg.trailing_profit_pullback_pct,
                        ) {
                            if act > 0.0
                                && pb > 0.0
                                && credit_inr > 0.0
                                && self.peak_mtm_inr >= credit_inr * act
                                && mtm_inr <= self.peak_mtm_inr - (credit_inr * pb)
                            {
                                trigger = Some("SMART_TRAILING_PROFIT_STOP");
                            }
                        }

                        if trigger.is_none() {
                            let confirm_needed = self.cfg.stop_loss_confirm_ticks.max(1);
                            let eval_ts = self.max_active_leg_tick_ts(cache).unwrap_or(now);
                            if confirm_needed <= 1
                                || self.last_sl_eval_ts_ns.map_or(true, |prev| eval_ts > prev)
                            {
                                self.last_sl_eval_ts_ns = Some(eval_ts);
                                if credit_inr > 0.0
                                    && mtm_inr <= -self.effective_condor_stop_loss_inr(credit_inr)
                                {
                                    self.sl_breach_streak = self.sl_breach_streak.saturating_add(1);
                                } else {
                                    self.sl_breach_streak = 0;
                                }
                            }
                            if self.sl_breach_streak >= confirm_needed {
                                trigger = Some("CREDIT_STOP_LOSS");
                            }
                        }
                    } else if is_carried_next_day
                        && spot_breached_short
                        && self.active_legs_emergency_gap_executable(now, &today, &hms, cache)
                    {
                        // Real overnight gap into a short strike with wide 09:15-09:16 spreads:
                        // BidAskGuard MUST NOT stall CREDIT_STOP_LOSS on executable gap-breach quotes.
                        let confirm_needed = self.cfg.stop_loss_confirm_ticks.max(1);
                        let eval_ts = self.max_active_leg_tick_ts(cache).unwrap_or(now);
                        if confirm_needed <= 1
                            || self.last_sl_eval_ts_ns.map_or(true, |prev| eval_ts > prev)
                        {
                            self.last_sl_eval_ts_ns = Some(eval_ts);
                            if credit_inr > 0.0
                                && mtm_inr <= -self.effective_condor_stop_loss_inr(credit_inr)
                            {
                                self.sl_breach_streak = self.sl_breach_streak.saturating_add(1);
                            } else {
                                self.sl_breach_streak = 0;
                            }
                        }
                        if self.sl_breach_streak >= confirm_needed {
                            trigger = Some("CREDIT_STOP_LOSS");
                        }
                    } else if let Some(eval_ts) = self.active_short_legs_stop_loss_healthy(
                        now,
                        &today,
                        is_carried_next_day,
                        cache,
                    ) {
                        // A stale or zero-bid far-OTM protective wing on the unthreatened side
                        // must NOT stall CREDIT_STOP_LOSS while short legs + threatened wing are healthy.
                        // Strictly key confirmation off `eval_ts` (validated legs only) so unvalidated
                        // far-OTM wing ticks cannot advance the confirmation streak on a single spike.
                        let confirm_needed = self.cfg.stop_loss_confirm_ticks.max(1);
                        if confirm_needed <= 1
                            || self.last_sl_eval_ts_ns.map_or(true, |prev| eval_ts > prev)
                        {
                            self.last_sl_eval_ts_ns = Some(eval_ts);
                            if credit_inr > 0.0
                                && mtm_inr <= -self.effective_condor_stop_loss_inr(credit_inr)
                            {
                                self.sl_breach_streak = self.sl_breach_streak.saturating_add(1);
                            } else {
                                self.sl_breach_streak = 0;
                            }
                        }
                        if self.sl_breach_streak >= confirm_needed {
                            trigger = Some("CREDIT_STOP_LOSS");
                        }
                    } else {
                        // Wide/stale/unhealthy quotes break consecutive confirmation streak
                        self.sl_breach_streak = 0;
                    }
                }

                if let Some(reason) = trigger {
                    self.last_exit_reason = Some(reason.into());
                    self.smart_walk_steps.clear();
                    self.smart_walk_attempt_ts.clear();
                    if !self.shorts_flat(cache) {
                        self.phase = CondorPhase::ExitingShorts {
                            reason: reason.into(),
                        };
                        return self.submit_short_covers(reason, clock, cache);
                    } else {
                        self.phase = CondorPhase::ExitingWings {
                            reason: reason.into(),
                        };
                        return self.submit_wing_releases(reason, clock, cache);
                    }
                }
                vec![]
            }
            CondorPhase::ExitingShorts { reason } => {
                if self.shorts_flat(cache) {
                    self.smart_walk_steps.clear();
                    self.smart_walk_attempt_ts.clear();
                    self.phase = CondorPhase::ExitingWings {
                        reason: reason.clone(),
                    };
                    let cmds = self.submit_wing_releases(&reason, clock, cache);
                    if self.all_legs_flat(cache) && cmds.is_empty() {
                        self.phase = CondorPhase::Done;
                    }
                    return cmds;
                }
                let mut cmds = if self.cfg.smart_pricing_enabled && Self::is_calm_exit_reason(&reason)
                {
                    self.walk_smart_pricing_orders(clock, cache, true, "VRP_SMART_COVER")
                } else {
                    vec![]
                };
                if cmds.is_empty() {
                    cmds = self.chase_stale_strategy_exits(clock, cache, &reason);
                }
                if cmds.is_empty() {
                    cmds.extend(self.submit_short_covers(&reason, clock, cache));
                }
                cmds
            }
            CondorPhase::ExitingWings { reason } => {
                if self.all_legs_flat(cache) {
                    self.phase = CondorPhase::Done;
                    return vec![];
                }
                let mut cmds = if self.cfg.smart_pricing_enabled && Self::is_calm_exit_reason(&reason)
                {
                    self.walk_smart_pricing_orders(clock, cache, true, "VRP_SMART_RELEASE")
                } else {
                    vec![]
                };
                if cmds.is_empty() {
                    cmds = self.chase_stale_strategy_exits(clock, cache, &reason);
                }
                if cmds.is_empty() {
                    cmds.extend(self.submit_wing_releases(&reason, clock, cache));
                }
                cmds
            }
            CondorPhase::Aborting { reason } => {
                if self.all_legs_flat(cache) {
                    self.phase = CondorPhase::Done;
                    return vec![];
                }
                let mut cmds = self.chase_stale_strategy_exits(clock, cache, &reason);
                if !self.shorts_flat(cache) {
                    cmds.extend(self.submit_short_covers(&reason, clock, cache));
                } else {
                    cmds.extend(self.submit_wing_releases(&reason, clock, cache));
                }
                cmds
            }
        }
    }

    fn try_enter(
        &mut self,
        snap: &OptionChainSnapshotEvent,
        clock: &SimClock,
        cache: &StateCache,
    ) -> Vec<StrategyCommand> {
        if self.phase != CondorPhase::Idle {
            return vec![];
        }
        if self.attempts > 0 && !self.cfg.allow_reentry {
            return vec![];
        }
        let now_ns = clock.now_ns();
        let clock_hms = clock.hms_ist();
        let hms = ns_to_ist_hms(snap.ts_event_ns);
        if clock_hms < self.cfg.entry_start_hms
            || clock_hms > self.cfg.entry_cutoff_hms
            || hms < self.cfg.entry_start_hms
            || hms > self.cfg.entry_cutoff_hms
        {
            return vec![];
        }
        let max_age_ns = (self.cfg.max_quote_age_sec * (NS_PER_SEC as f64)) as i64;
        if snap.ts_event_ns > now_ns || (now_ns - snap.ts_event_ns) > max_age_ns {
            self.record_skip("STALE_OPTION_CHAIN");
            return vec![];
        }
        if self.cfg.blocked_by_macro_event {
            self.record_skip(format!(
                "MACRO_EVENT_BLOCKED({})",
                self.cfg
                    .macro_event_reason
                    .as_deref()
                    .unwrap_or("pre_market_gate")
            ));
            return vec![];
        }
        let spot = snap.spot_price.to_inr();
        if spot <= 0.0 || snap.strikes.len() < 5 {
            self.record_skip("INSUFFICIENT_CHAIN_STRIKES");
            return vec![];
        }

        // 0. Mandatory expiry date validation (reject malformed/expired contracts for ALL presets)
        //    plus optional upper DTE gate (e.g. `max_dte_calendar_days = Some(0)` for 0-DTE only).
        let today = ns_to_ist_date(snap.ts_event_ns);
        let dte = match calendar_days_between(&today, &snap.expiry) {
            Some(d) if (0..=1825).contains(&d) => d,
            Some(d) if d < 0 => {
                self.record_skip(format!("EXPIRED_CONTRACT(dte={d},expiry={})", snap.expiry));
                return vec![];
            }
            Some(d) => {
                self.record_skip(format!("UNREALISTIC_FAR_EXPIRY(dte={d},expiry={})", snap.expiry));
                return vec![];
            }
            None => {
                self.record_skip(format!("INVALID_EXPIRY_DATE({})", snap.expiry));
                return vec![];
            }
        };
        if let Some(min_dte) = self.cfg.min_dte_calendar_days {
            if dte < min_dte {
                self.record_skip(format!("DTE_OUT_OF_RANGE(dte={dte},min={min_dte})"));
                return vec![];
            }
        }
        if let Some(max_dte) = self.cfg.max_dte_calendar_days {
            if dte > max_dte {
                self.record_skip(format!("DTE_OUT_OF_RANGE(dte={dte},max={max_dte})"));
                return vec![];
            }
        }

        // 1. Opening gap & early-range shock filters
        if let (Some(prev), Some(open)) = (self.cfg.prior_close_spot, self.open_spot) {
            if prev > 0.0 {
                let gap_pct = ((open - prev).abs() / prev) * 100.0;
                if gap_pct > self.cfg.max_open_gap_pct {
                    self.record_skip(format!(
                        "OPEN_GAP_SHOCK({gap_pct:.2}%>{:.2}%)",
                        self.cfg.max_open_gap_pct
                    ));
                    return vec![];
                }
            }
        }
        if let (Some(open), Some(hi), Some(lo)) =
            (self.open_spot, self.session_high_spot, self.session_low_spot)
        {
            if open > 0.0 {
                let early_range_pct = ((hi - lo) / open) * 100.0;
                let drift_pct = ((spot - open).abs() / open) * 100.0;
                if early_range_pct > self.cfg.max_early_range_pct
                    || drift_pct > self.cfg.max_early_range_pct
                {
                    self.record_skip(format!(
                        "EARLY_RANGE_SHOCK(range={early_range_pct:.2}%,drift={drift_pct:.2}%)"
                    ));
                    return vec![];
                }
            }
        }

        // 2. Causal Volatility Regime & VRP gate:
        //    - Market volatility regime [min_atm_iv_pct, max_atm_iv_pct] uses live/prior India VIX
        //      when available (falling back to live ATM IV only if VIX is unavailable), preventing
        //      0-DTE Black-Scholes calendar-time IV inflation from falsely blocking calm expiry mornings.
        //    - VRP richness (vol - rv >= min_vrp_vol_pts) checks the chain's own live ATM IV when available.
        let atm = snap
            .strikes
            .iter()
            .min_by_key(|r| (r.strike.0 - snap.spot_price.0).abs())
            .unwrap();
        let c_iv = Self::normalize_iv_pct(atm.call_iv);
        let p_iv = Self::normalize_iv_pct(atm.put_iv);
        let chain_atm_iv = if c_iv > 0.0 && p_iv > 0.0 {
            0.5 * (c_iv + p_iv)
        } else if c_iv > 0.0 || p_iv > 0.0 {
            c_iv.max(p_iv)
        } else {
            0.0
        };
        let live_or_prior_vix = self.latest_india_vix_pct.or(self.cfg.india_vix_pct);
        let regime_vol = live_or_prior_vix.unwrap_or(chain_atm_iv);
        if regime_vol < self.cfg.min_atm_iv_pct || regime_vol > self.cfg.max_atm_iv_pct {
            self.record_skip(format!(
                "IV_OUT_OF_RANGE({regime_vol:.2}% not in [{:.1},{:.1}])",
                self.cfg.min_atm_iv_pct, self.cfg.max_atm_iv_pct
            ));
            return vec![];
        }
        let vrp_vol = if chain_atm_iv > 0.0 {
            chain_atm_iv
        } else {
            live_or_prior_vix.unwrap_or(0.0)
        };
        if self.cfg.min_vrp_vol_pts > 0.0 {
            let Some(rv) = self.reference_rv_pct(&today, snap.ts_event_ns) else {
                self.record_skip("MISSING_CAUSAL_RV_ESTIMATE");
                return vec![];
            };
            let vrp = vrp_vol - rv;
            if vrp < self.cfg.min_vrp_vol_pts {
                self.record_skip(format!(
                    "INSUFFICIENT_VRP(iv={vrp_vol:.2}-rv={rv:.2}={vrp:.2}<{:.2})",
                    self.cfg.min_vrp_vol_pts
                ));
                return vec![];
            }
        }

        // 3. Deterministic 4-leg strike selection (strictly long_pe < short_pe < short_ce < long_ce)
        let atm_k = atm.strike.to_inr();
        let strike_step = strike_step_for_underlying(&self.cfg.underlying);
        let short_offset_pts = match self.cfg.short_offset_pct {
            Some(pct) if pct.is_finite() && pct > 0.0 => {
                (((spot * pct / 100.0) / strike_step).round() * strike_step).max(strike_step)
            }
            _ => self.cfg.short_offset_points,
        };
        let target_short_ce = atm_k + short_offset_pts;
        let target_long_ce = target_short_ce + self.cfg.wing_width_points;
        let target_short_pe = atm_k - short_offset_pts;
        let target_long_pe = target_short_pe - self.cfg.wing_width_points;

        let max_strike_dev = FixedPrice::from_inr(strike_step).0;
        let pick = |target: f64| {
            let target_fp = FixedPrice::from_inr(target).0;
            snap.strikes
                .iter()
                .min_by_key(|r| (r.strike.0 - target_fp).abs())
                .filter(|r| (r.strike.0 - target_fp).abs() <= max_strike_dev)
        };
        let (Some(sce_row), Some(lce_row), Some(spe_row), Some(lpe_row)) = (
            pick(target_short_ce),
            pick(target_long_ce),
            pick(target_short_pe),
            pick(target_long_pe),
        ) else {
            self.record_skip("STRIKE_SELECTION_FAILED");
            return vec![];
        };

        if !(lpe_row.strike < spe_row.strike
            && spe_row.strike < sce_row.strike
            && sce_row.strike < lce_row.strike)
        {
            self.record_skip("NON_DISTINCT_CONDOR_STRIKES");
            return vec![];
        }

        let (Some(short_ce), Some(long_ce), Some(short_pe), Some(long_pe)) = (
            sce_row.call_id.clone(),
            lce_row.call_id.clone(),
            spe_row.put_id.clone(),
            lpe_row.put_id.clone(),
        ) else {
            self.record_skip("MISSING_LEG_INSTRUMENT_IDS");
            return vec![];
        };

        let leg_checks = [
            (&short_ce, OptionRight::Ce, sce_row.strike),
            (&long_ce, OptionRight::Ce, lce_row.strike),
            (&short_pe, OptionRight::Pe, spe_row.strike),
            (&long_pe, OptionRight::Pe, lpe_row.strike),
        ];
        for (id, expected_right, expected_strike) in leg_checks {
            let Some(inst) = cache.instruments.get(id) else {
                self.record_skip(format!("UNREGISTERED_INSTRUMENT:{id}"));
                return vec![];
            };
            let und_ok = inst
                .underlying
                .as_deref()
                .map(|u| u.eq_ignore_ascii_case(&snap.underlying))
                .unwrap_or(false);
            let exp_ok = inst.expiry.as_deref() == Some(snap.expiry.as_str());
            let right_ok = inst.right == Some(expected_right);
            let strike_ok = inst
                .strike
                .map(|k| (k.0 - expected_strike.0).abs() <= 1)
                .unwrap_or(false);
            if inst.segment != Segment::IndexOption || !und_ok || !exp_ok || !right_ok || !strike_ok
            {
                self.record_skip(format!(
                    "CONTRACT_METADATA_MISMATCH:{id}(snap={}:{})",
                    snap.underlying, snap.expiry
                ));
                return vec![];
            }
        }

        // 4. Quote spread, depth, freshness & executable net credit gate
        let now = clock.now_ns();
        let (sce_bid, _) = match self.validate_leg_quote(&short_ce, now, cache, false) {
            Ok(q) => q,
            Err(r) => {
                self.record_skip(r);
                return vec![];
            }
        };
        let (_, lce_ask) = match self.validate_leg_quote(&long_ce, now, cache, true) {
            Ok(q) => q,
            Err(r) => {
                self.record_skip(r);
                return vec![];
            }
        };
        let (spe_bid, _) = match self.validate_leg_quote(&short_pe, now, cache, false) {
            Ok(q) => q,
            Err(r) => {
                self.record_skip(r);
                return vec![];
            }
        };
        let (_, lpe_ask) = match self.validate_leg_quote(&long_pe, now, cache, true) {
            Ok(q) => q,
            Err(r) => {
                self.record_skip(r);
                return vec![];
            }
        };

        let est_credit = (sce_bid + spe_bid) - (lce_ask + lpe_ask);
        if est_credit < self.cfg.min_net_credit_inr_per_qty {
            self.record_skip(format!(
                "INSUFFICIENT_CREDIT({est_credit:.2}<{:.2})",
                self.cfg.min_net_credit_inr_per_qty
            ));
            return vec![];
        }

        let lot_size = cache.instruments.get(&short_ce).unwrap().lot_size;
        let mult = if self.cfg.risk_multiplier.is_finite() {
            self.cfg.risk_multiplier.clamp(0.0, 1.0)
        } else {
            0.0
        };
        let eff_lots = ((self.cfg.lots.max(1) as f64) * mult).floor() as i64;
        if eff_lots <= 0 {
            self.record_skip(format!(
                "RISK_MULTIPLIER_BELOW_ONE_LOT(lots={},mult={mult:.2})",
                self.cfg.lots.max(1)
            ));
            return vec![];
        }
        let qty = lot_size * eff_lots;
        self.attempts += 1;
        let basket_id = format!(
            "IC-{}-{}-{}",
            snap.expiry,
            atm_k as i64,
            self.attempts
        );
        self.entry_spot = Some(spot);
        self.entry_date = Some(today);
        self.entry_expiry = Some(snap.expiry.clone());
        self.last_skip_reason = None;
        self.legs = Some(CondorLegs {
            short_ce: short_ce.clone(),
            long_ce: long_ce.clone(),
            short_pe: short_pe.clone(),
            long_pe: long_pe.clone(),
            short_ce_strike: sce_row.strike.to_inr(),
            short_pe_strike: spe_row.strike.to_inr(),
            qty,
        });
        self.phase = CondorPhase::Entering {
            basket_id: basket_id.clone(),
            submitted_ns: now,
        };

        if self.cfg.smart_pricing_enabled {
            self.smart_entry_shorts_submitted = false;
            self.smart_phase_b_est_credit = None;
            self.smart_walk_steps.clear();
            self.smart_walk_attempt_ts.clear();
            let mk_wing = |iid: String, tag: &str| OrderIntentCommand {
                ts_ns: now,
                strategy_id: self.id.clone(),
                instrument_id: iid.clone(),
                side: Side::Buy,
                qty,
                order_type: OrderType::Limit,
                limit_price: self.smart_limit_price(&iid, Side::Buy, 0, cache),
                trigger_price: None,
                stop_loss_price: None,
                reduce_only: false,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: tag.into(),
            };
            return vec![
                StrategyCommand::Order(mk_wing(long_ce, "IC_SMART_WING_BUY_CE")),
                StrategyCommand::Order(mk_wing(long_pe, "IC_SMART_WING_BUY_PE")),
            ];
        }

        let per_leg_stop = self.per_leg_stop_offset_inr(est_credit, qty);
        let mk = |iid: String, side: Side, has_hedge: bool, tag: &str| {
            let sl = if side == Side::Sell {
                cache
                    .latest_ticks
                    .get(&iid)
                    .filter(|t| t.bid.is_positive())
                    .map(|t| FixedPrice::from_inr(t.bid.to_inr() + per_leg_stop))
            } else {
                None
            };
            OrderIntentCommand {
                ts_ns: now,
                strategy_id: self.id.clone(),
                instrument_id: iid,
                side,
                qty,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: sl,
                reduce_only: false,
                has_protective_hedge: has_hedge,
                is_emergency_flatten: false,
                basket_id: None,
                tag: tag.into(),
            }
        };

        vec![StrategyCommand::Basket(BasketIntentCommand {
            ts_ns: now,
            strategy_id: self.id.clone(),
            basket_id,
            legs: vec![
                mk(long_ce, Side::Buy, false, "IC_WING_BUY_CE"),
                mk(long_pe, Side::Buy, false, "IC_WING_BUY_PE"),
                mk(short_ce, Side::Sell, true, "IC_SHORT_SELL_CE"),
                mk(short_pe, Side::Sell, true, "IC_SHORT_SELL_PE"),
            ],
            tag: format!("{}_VRP_IRON_CONDOR", self.cfg.underlying.to_ascii_uppercase()),
        })]
    }
}

impl Strategy for NiftyVrpIronCondorStrategy {
    fn id(&self) -> &str {
        &self.id
    }

    fn on_tick(
        &mut self,
        tick: &TickEvent,
        clock: &SimClock,
        cache: &StateCache,
    ) -> Vec<StrategyCommand> {
        if tick.instrument_id == spot_instrument_id_for_underlying(&self.cfg.underlying) {
            self.update_spot(tick.ts_event_ns, tick.ltp.to_inr());
        } else if tick.instrument_id == "NSE:IDX:INDIAVIX" {
            self.update_india_vix(tick.ts_event_ns, tick.ltp.to_inr());
        }
        self.manage_open_lifecycle(clock, cache)
    }

    fn on_option_chain(
        &mut self,
        snap: &OptionChainSnapshotEvent,
        clock: &SimClock,
        cache: &StateCache,
    ) -> Vec<StrategyCommand> {
        if snap.underlying.to_uppercase() != self.cfg.underlying.to_uppercase() {
            return vec![];
        }
        self.update_spot(snap.ts_event_ns, snap.spot_price.to_inr());
        if self.phase == CondorPhase::Idle {
            return self.try_enter(snap, clock, cache);
        }
        self.manage_open_lifecycle(clock, cache)
    }

    fn on_timer(&mut self, clock: &SimClock, cache: &StateCache) -> Vec<StrategyCommand> {
        self.manage_open_lifecycle(clock, cache)
    }

    fn on_fill(&mut self, fill: &FillEvent, _cache: &StateCache) {
        if fill.strategy_id != self.id {
            return;
        }
        *self
            .fill_vwap_num
            .entry(fill.instrument_id.clone())
            .or_insert(0.0) += fill.price.to_inr() * (fill.qty as f64);
        *self
            .fill_vwap_qty
            .entry(fill.instrument_id.clone())
            .or_insert(0) += fill.qty;
    }

    fn last_skip_reason(&self) -> Option<&str> {
        self.last_skip_reason.as_deref()
    }

    fn last_exit_reason(&self) -> Option<&str> {
        self.last_exit_reason.as_deref()
    }

    fn skip_reason_counts(&self) -> Option<&BTreeMap<String, u64>> {
        Some(&self.skip_reason_counts)
    }

    fn allows_nrml_overnight_carry(&self) -> bool {
        self.cfg.allow_overnight_carry
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::{ist_ymd_hms_to_ns, NS_PER_MS};
    use crate::events::{KernelEvent, OptionStrikeQuote};
    use crate::greeks::black76_greeks;
    use crate::instruments::{Exchange, Instrument, InstrumentRegistry, OptionRight};
    use crate::kernel::TradingKernel;
    use crate::money::RoundDir;
    use crate::risk::Policy;

    fn policy() -> Policy {
        Policy::from_json_str(include_str!("../../../../config/policy.json")).unwrap()
    }

    fn nifty_registry(expiry: &str) -> InstrumentRegistry {
        let mut reg = InstrumentRegistry::new();
        for i in -10..=10 {
            let k = 25500.0 + (i as f64) * 50.0;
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
        reg
    }

    fn emit_chain_and_ticks(
        k: &mut TradingKernel,
        ts_ns: i64,
        expiry: &str,
        spot: f64,
        tte_days: f64,
        iv_dec: f64,
        zero_depth_id: Option<&str>,
    ) {
        let tte = (tte_days / 365.0).max(0.0005);
        let tick_sz = FixedPrice::from_inr(0.05);
        let mut rows = Vec::new();
        for i in -10..=10 {
            let strike = 25500.0 + (i as f64) * 50.0;
            let skew = iv_dec + 0.35 * ((strike - spot).abs() / spot);
            let cg = black76_greeks(spot, strike, tte, skew, OptionRight::Ce, 0.065);
            let pg = black76_greeks(spot, strike, tte, skew, OptionRight::Pe, 0.065);
            let cid = format!("NFO:OPT:NIFTY:{expiry}:{}:CE", strike as i64);
            let pid = format!("NFO:OPT:NIFTY:{expiry}:{}:PE", strike as i64);

            for (iid, g) in [(&cid, cg), (&pid, pg)] {
                let ltp = FixedPrice::from_inr(g.price.max(2.0))
                    .round_to_tick(tick_sz, RoundDir::Nearest);
                let half_sp = FixedPrice::from_inr((ltp.to_inr() * 0.004).max(0.10))
                    .round_to_tick(tick_sz, RoundDir::Up);
                let depth = if zero_depth_id == Some(iid.as_str()) {
                    0
                } else {
                    650
                };
                k.feed_event(KernelEvent::Tick(TickEvent {
                    ts_event_ns: ts_ns,
                    instrument_id: iid.clone(),
                    ltp,
                    bid: FixedPrice((ltp.0 - half_sp.0).max(500))
                        .round_to_tick(tick_sz, RoundDir::Down),
                    ask: FixedPrice(ltp.0 + half_sp.0).round_to_tick(tick_sz, RoundDir::Up),
                    bid_qty: depth,
                    ask_qty: depth,
                    volume: 100_000,
                    oi: 1_500_000,
                    iv: Some(skew * 100.0),
                    delta: Some(g.delta),
                }));
            }
            rows.push(OptionStrikeQuote {
                strike: FixedPrice::from_inr(strike),
                call_id: Some(cid),
                put_id: Some(pid),
                call_ltp: FixedPrice::from_inr(cg.price.max(2.0))
                    .round_to_tick(tick_sz, RoundDir::Nearest),
                put_ltp: FixedPrice::from_inr(pg.price.max(2.0))
                    .round_to_tick(tick_sz, RoundDir::Nearest),
                call_iv: skew * 100.0,
                put_iv: skew * 100.0,
                call_delta: cg.delta,
                put_delta: pg.delta,
            });
        }
        k.feed_event(KernelEvent::OptionChain(OptionChainSnapshotEvent {
            ts_event_ns: ts_ns,
            underlying: "NIFTY".into(),
            expiry: expiry.into(),
            spot_price: FixedPrice::from_inr(spot),
            strikes: rows,
        }));
    }

    fn base_cfg() -> NiftyVrpConfig {
        NiftyVrpConfig {
            short_offset_points: 100.0,
            wing_width_points: 200.0,
            prior_close_spot: Some(25500.0),
            trailing_rv_pct: Some(9.5),
            min_vrp_vol_pts: 3.0,
            min_net_credit_inr_per_qty: 10.0,
            ..NiftyVrpConfig::default()
        }
    }

    #[test]
    fn buy_before_sell_entry_and_short_cover_before_wing_release_on_profit_target() {
        let expiry = "2026-11-26";
        let start = ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
        let mut k = TradingKernel::new(policy(), start, nifty_registry(expiry), true, 42);
        k.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(base_cfg())));

        // 09:30 IST entry snapshot + ticks
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
        emit_chain_and_ticks(&mut k, t0, expiry, 25500.0, 0.25, 0.16, None);

        // Immediately after 09:30, ONLY the 2 protective BUY wings must be submitted; zero SELL orders yet!
        assert_eq!(k.cache.orders.len(), 2);
        assert!(k.cache.orders.values().all(|o| o.side == Side::Buy));

        // Next tick (+1s) fills BOTH BUY wings and immediately releases the 2 short SELL legs
        emit_chain_and_ticks(&mut k, t0 + NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
        assert_eq!(k.cache.orders.len(), 4);
        assert_eq!(k.cache.fills.len(), 2);
        assert!(k.cache.fills.iter().all(|f| f.side == Side::Buy));

        // Next tick (+2s) fills BOTH short SELL legs -> full 4-leg Iron Condor active
        emit_chain_and_ticks(&mut k, t0 + 2 * NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
        assert_eq!(k.cache.fills.len(), 4);
        assert_eq!(k.cache.open_positions(Some("index_fno")).len(), 4);

        // Verify RiskEngine itself physically blocks releasing a protective BUY wing while short is open!
        let illegal_wing_sell = OrderIntentCommand {
            ts_ns: t0 + 3 * NS_PER_SEC,
            strategy_id: "rogue".into(),
            instrument_id: format!("NFO:OPT:NIFTY:{expiry}:25800:CE"),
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
            tag: "ILLEGAL_WING_RELEASE".into(),
        };
        let v = k.risk.evaluate(&illegal_wing_sell, &k.clock, &k.cache);
        assert!(!v.approved);
        assert_eq!(v.reason, "CANNOT_RELEASE_PROTECTIVE_HEDGE_BEFORE_SHORT_COVERED");

        // Calm theta & IV crush by 13:00 IST -> profit target triggers!
        let t_decay = ist_ymd_hms_to_ns(2026, 11, 25, 13, 0, 0);
        emit_chain_and_ticks(&mut k, t_decay, expiry, 25500.0, 0.08, 0.095, None);
        // Must have submitted ONLY the 2 BUY-to-cover short orders (total orders = 6), NOT long wing sells yet!
        assert_eq!(k.cache.orders.len(), 6);
        let exit_orders: Vec<_> = k
            .cache
            .orders
            .values()
            .filter(|o| o.reduce_only)
            .collect();
        assert_eq!(exit_orders.len(), 2);
        assert!(exit_orders.iter().all(|o| o.side == Side::Buy));

        // Next tick (+1s): short covers fill -> protective BUY wing SELL orders released (total orders = 8)
        emit_chain_and_ticks(&mut k, t_decay + NS_PER_SEC, expiry, 25500.0, 0.08, 0.095, None);
        assert_eq!(k.cache.fills.len(), 6);
        assert_eq!(k.cache.orders.len(), 8);

        // Next tick (+2s): wing sells fill -> 100% flat, positive net P&L, clean reconciliation!
        emit_chain_and_ticks(&mut k, t_decay + 2 * NS_PER_SEC, expiry, 25500.0, 0.08, 0.095, None);
        let rep = k.report(100);
        let fno = &rep.books["index_fno"];
        assert_eq!(fno.open_positions, 0);
        assert_eq!(fno.fills_count, 8);
        assert!(fno.gross_pnl > 0.0);
        assert_eq!(k.venue.fee_profile(), crate::costs::FeeProfile::KotakApiZero);
        assert!(
            fno.total_fees > 0.0 && fno.total_fees < 60.0,
            "expected statutory-only Kotak zero-brokerage fees in (0, 60), got {}",
            fno.total_fees
        );
        assert!(fno.net_pnl > 0.0);
        assert!(rep.reconcile_clean);

        // Verify chronological fill invariant across the entire WAL:
        // Fills 0..2 = entry BUY wings, 2..4 = entry SELL shorts, 4..6 = exit BUY short covers, 6..8 = exit SELL wings
        assert_eq!(k.cache.fills[0].side, Side::Buy);
        assert_eq!(k.cache.fills[1].side, Side::Buy);
        assert_eq!(k.cache.fills[2].side, Side::Sell);
        assert_eq!(k.cache.fills[3].side, Side::Sell);
        assert_eq!(k.cache.fills[4].side, Side::Buy);
        assert_eq!(k.cache.fills[5].side, Side::Buy);
        assert_eq!(k.cache.fills[6].side, Side::Sell);
        assert_eq!(k.cache.fills[7].side, Side::Sell);
    }

    #[test]
    fn partial_wing_fill_aborts_cleanly_with_zero_naked_short() {
        let expiry = "2026-11-26";
        let start = ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
        let mut cfg = base_cfg();
        cfg.wing_fill_timeout_sec = 5;
        let mut k = TradingKernel::new(policy(), start, nifty_registry(expiry), true, 42);
        k.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg)));

        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
        emit_chain_and_ticks(&mut k, t0, expiry, 25500.0, 0.25, 0.16, None);
        assert_eq!(k.cache.orders.len(), 2);

        // On next tick, 25800 CE fills, but 25200 PE has ZERO displayed depth -> fails to fill!
        let blocked_pe = format!("NFO:OPT:NIFTY:{expiry}:25200:PE");
        emit_chain_and_ticks(&mut k, t0 + NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, Some(&blocked_pe));
        assert_eq!(k.cache.fills.len(), 1);
        assert_eq!(k.cache.orders.len(), 2); // ZERO short legs released!

        // Advance past wing_fill_timeout_sec (5s) -> strategy cancels 25200 PE and unwinds filled 25800 CE!
        emit_chain_and_ticks(&mut k, t0 + 6 * NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
        emit_chain_and_ticks(&mut k, t0 + 7 * NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);

        // Verify ZERO short option SELLs were ever opened; filled wing unwound cleanly to flat
        let opened_shorts = k
            .cache
            .orders
            .values()
            .filter(|o| !o.reduce_only && o.side == Side::Sell)
            .count();
        assert_eq!(opened_shorts, 0);
        let rep = k.report(50);
        assert_eq!(rep.books["index_fno"].open_positions, 0);
        assert!(rep.reconcile_clean);
    }

    #[test]
    fn flash_crash_stop_loss_exits_shorts_before_wings_and_reprices_cleanly() {
        let expiry = "2026-11-26";
        let start = ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
        let mut k = TradingKernel::new(policy(), start, nifty_registry(expiry), true, 42);
        k.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(base_cfg())));

        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
        emit_chain_and_ticks(&mut k, t0, expiry, 25500.0, 0.25, 0.16, None);
        emit_chain_and_ticks(&mut k, t0 + NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
        emit_chain_and_ticks(&mut k, t0 + 2 * NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
        assert_eq!(k.cache.open_positions(Some("index_fno")).len(), 4);

        // Sudden -2.5% NIFTY crash (25500 -> 24862.5) + IV spike to 26%!
        let t_crash = ist_ymd_hms_to_ns(2026, 11, 25, 10, 15, 0);
        emit_chain_and_ticks(&mut k, t_crash, expiry, 24862.5, 0.24, 0.26, None);
        // Further gap down to force chase re-pricing on resting short-cover orders!
        emit_chain_and_ticks(&mut k, t_crash + 500 * NS_PER_MS, expiry, 24780.0, 0.24, 0.28, None);
        emit_chain_and_ticks(&mut k, t_crash + NS_PER_SEC, expiry, 24780.0, 0.24, 0.28, None);
        emit_chain_and_ticks(&mut k, t_crash + 2 * NS_PER_SEC, expiry, 24780.0, 0.24, 0.28, None);
        emit_chain_and_ticks(&mut k, t_crash + 3 * NS_PER_SEC, expiry, 24780.0, 0.24, 0.28, None);

        let rep = k.report(80);
        assert_eq!(rep.books["index_fno"].open_positions, 0);
        assert!(rep.reconcile_clean);
        // Verify all short-cover fills completed strictly BEFORE any long-wing sell fill
        let last_short_cover_idx = k
            .cache
            .fills
            .iter()
            .enumerate()
            .filter(|(i, f)| *i >= 4 && f.side == Side::Buy)
            .map(|(i, _)| i)
            .max()
            .unwrap();
        let first_wing_sell_idx = k
            .cache
            .fills
            .iter()
            .enumerate()
            .filter(|(i, f)| *i >= 4 && f.side == Side::Sell)
            .map(|(i, _)| i)
            .min()
            .unwrap();
        assert!(last_short_cover_idx < first_wing_sell_idx);
    }

    #[test]
    fn hard_flatten_1512_covers_shorts_before_releasing_wings() {
        let expiry = "2026-11-26";
        let start = ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
        let mut cfg = base_cfg();
        // Set strategy exit_hms past 15:12 to prove RiskEngine/OMS 15:12 hard flatten itself sequences safely!
        cfg.exit_hms = "15:25:00".into();
        let mut k = TradingKernel::new(policy(), start, nifty_registry(expiry), true, 42);
        k.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg)));

        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
        emit_chain_and_ticks(&mut k, t0, expiry, 25500.0, 0.25, 0.16, None);
        emit_chain_and_ticks(&mut k, t0 + NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
        emit_chain_and_ticks(&mut k, t0 + 2 * NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
        assert_eq!(k.cache.open_positions(Some("index_fno")).len(), 4);

        // Jump to 15:12:00 IST -> hard flatten triggers!
        let t_flat = ist_ymd_hms_to_ns(2026, 11, 25, 15, 12, 0);
        emit_chain_and_ticks(&mut k, t_flat, expiry, 25510.0, 0.10, 0.15, None);
        // At 15:12:00, ONLY short-cover BUY orders must be active; protective BUY wings MUST still be held!
        let active_at_1512 = k.cache.active_orders(Some("index_fno"));
        assert!(!active_at_1512.is_empty());
        assert!(active_at_1512.iter().all(|o| o.side == Side::Buy && o.is_emergency_flatten));

        // Next ticks fill short covers -> OMS automatically releases protective wing sells -> fills to 100% flat!
        emit_chain_and_ticks(&mut k, t_flat + NS_PER_SEC, expiry, 25510.0, 0.10, 0.15, None);
        emit_chain_and_ticks(&mut k, t_flat + 2 * NS_PER_SEC, expiry, 25510.0, 0.10, 0.15, None);

        let rep = k.report(80);
        assert_eq!(rep.books["index_fno"].open_positions, 0);
        assert_eq!(rep.books["index_fno"].fills_count, 8);
        assert!(rep.reconcile_clean);
    }

    #[test]
    fn expiry_day_margin_allows_1_lot_and_blocks_2_lots_and_gates_stale_or_low_vrp() {
        // 1. Expiry day (trade date == expiry date): 1 lot fits ₹1,00,000 (~₹78k), 2 lots rejected (~₹156k)
        let expiry = "2026-11-26";
        let start = ist_ymd_hms_to_ns(2026, 11, 26, 9, 15, 0);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 26, 9, 30, 0);

        let mut k1 = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        k1.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(base_cfg())));
        emit_chain_and_ticks(&mut k1, t0, expiry, 25500.0, 0.18, 0.18, None);
        emit_chain_and_ticks(&mut k1, t0 + NS_PER_SEC, expiry, 25500.0, 0.18, 0.18, None);
        emit_chain_and_ticks(&mut k1, t0 + 2 * NS_PER_SEC, expiry, 25500.0, 0.18, 0.18, None);
        assert_eq!(k1.cache.open_positions(Some("index_fno")).len(), 4);

        let mut cfg2 = base_cfg();
        cfg2.lots = 2; // 130 qty on expiry day exceeds ₹1,00,000 margin -> short leg rejected -> clean abort!
        let mut k2 = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        k2.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg2)));
        emit_chain_and_ticks(&mut k2, t0, expiry, 25500.0, 0.18, 0.18, None);
        emit_chain_and_ticks(&mut k2, t0 + NS_PER_SEC, expiry, 25500.0, 0.18, 0.18, None);
        emit_chain_and_ticks(&mut k2, t0 + 2 * NS_PER_SEC, expiry, 25500.0, 0.18, 0.18, None);
        assert_eq!(k2.cache.open_positions(Some("index_fno")).len(), 0);
        assert!(k2.reconcile_now());

        // 2. Low VRP (IV 11% vs RV 10% < 3.0 min_vrp) -> skips entry completely
        let mut k3 = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        k3.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(base_cfg())));
        emit_chain_and_ticks(&mut k3, t0, expiry, 25500.0, 1.0, 0.11, None);
        assert_eq!(k3.cache.orders.len(), 0);

        // 3. Zero-depth leg -> skips entry completely
        let mut k4 = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        k4.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(base_cfg())));
        let dead_leg = format!("NFO:OPT:NIFTY:{expiry}:25600:CE");
        emit_chain_and_ticks(&mut k4, t0, expiry, 25500.0, 1.0, 0.18, Some(&dead_leg));
        assert_eq!(k4.cache.orders.len(), 0);

        // 4. Stale option ticks (>10s older than option chain) -> skips entry completely
        let mut k5 = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        k5.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(base_cfg())));
        // Seed ticks at 09:29:40, then send OptionChain at 09:30:00 (20s stale!)
        let t_stale = ist_ymd_hms_to_ns(2026, 11, 26, 9, 29, 40);
        emit_chain_and_ticks(&mut k5, t_stale, expiry, 25500.0, 1.0, 0.18, None);
        let stale_chain = k5
            .cache
            .option_chains
            .get(&("NIFTY".into(), expiry.into()))
            .cloned()
            .unwrap();
        let mut fresh_ts_chain = stale_chain;
        fresh_ts_chain.ts_event_ns = t0;
        k5.feed_event(KernelEvent::OptionChain(fresh_ts_chain));
        assert_eq!(k5.cache.orders.len(), 0);
    }

    #[test]
    fn dte_gate_and_spot_scaled_offset_pct_work_deterministically() {
        let expiry = "2026-11-26";
        // Non-expiry day (DTE=1): max_dte_calendar_days=Some(0) MUST skip entry cleanly
        let start_d1 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
        let t_d1 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
        let mut cfg_v2 = base_cfg();
        cfg_v2.short_offset_pct = Some(0.8); // 0.8% of 25500 = 204 -> rounds to 200 pts
        cfg_v2.wing_width_points = 200.0;
        cfg_v2.max_dte_calendar_days = Some(0);
        cfg_v2.min_net_credit_inr_per_qty = 1.0;

        let mut k_skip = TradingKernel::new(policy(), start_d1, nifty_registry(expiry), false, 42);
        k_skip.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg_v2.clone())));
        emit_chain_and_ticks(&mut k_skip, t_d1, expiry, 25500.0, 1.0, 0.18, None);
        assert_eq!(k_skip.cache.orders.len(), 0);

        // Expiry day (DTE=0): enters cleanly at spot-scaled 200-pt shorts (25700 CE / 25300 PE) and 200-pt wings (25900 / 25100)
        let start_d0 = ist_ymd_hms_to_ns(2026, 11, 26, 9, 15, 0);
        let t_d0 = ist_ymd_hms_to_ns(2026, 11, 26, 9, 30, 0);
        let mut k_enter = TradingKernel::new(policy(), start_d0, nifty_registry(expiry), false, 42);
        k_enter.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg_v2)));
        emit_chain_and_ticks(&mut k_enter, t_d0, expiry, 25500.0, 0.30, 0.22, None);
        emit_chain_and_ticks(&mut k_enter, t_d0 + NS_PER_SEC, expiry, 25500.0, 0.30, 0.22, None);
        emit_chain_and_ticks(&mut k_enter, t_d0 + 2 * NS_PER_SEC, expiry, 25500.0, 0.30, 0.22, None);
        assert_eq!(k_enter.cache.open_positions(Some("index_fno")).len(), 4);
        assert_eq!(k_enter.cache.position("index_fno", "NFO:OPT:NIFTY:2026-11-26:25700:CE").net_qty, -65);
        assert_eq!(k_enter.cache.position("index_fno", "NFO:OPT:NIFTY:2026-11-26:25900:CE").net_qty, 65);
        assert_eq!(k_enter.cache.position("index_fno", "NFO:OPT:NIFTY:2026-11-26:25300:PE").net_qty, -65);
        assert_eq!(k_enter.cache.position("index_fno", "NFO:OPT:NIFTY:2026-11-26:25100:PE").net_qty, 65);
    }

    #[test]
    fn legacy_config_json_deserializes_with_smart_features_disabled_by_default() {
        let legacy = serde_json::json!({
            "underlying": "NIFTY",
            "lots": 1,
            "short_offset_points": 200.0,
            "wing_width_points": 200.0,
            "entry_start_hms": "09:30:00",
            "entry_cutoff_hms": "11:30:00",
            "exit_hms": "15:05:00",
            "min_vrp_vol_pts": 2.0,
            "min_atm_iv_pct": 10.0,
            "max_atm_iv_pct": 25.0,
            "max_open_gap_pct": 1.25,
            "max_early_range_pct": 0.85,
            "prior_close_spot": null,
            "trailing_rv_pct": null,
            "india_vix_pct": null,
            "min_net_credit_inr_per_qty": 12.0,
            "max_leg_spread_bps": 250.0,
            "min_leg_depth_qty": 65,
            "max_quote_age_sec": 10.0,
            "profit_target_pct_of_credit": 0.45,
            "stop_loss_mult_of_credit": 1.50,
            "max_spot_move_stop_pct": 1.25,
            "wing_fill_timeout_sec": 15,
            "allow_reentry": false
        });
        let cfg: NiftyVrpConfig = serde_json::from_value(legacy).unwrap();
        assert!(!cfg.enable_bid_ask_guard);
        assert_eq!(cfg.stop_loss_confirm_ticks, 1);
        assert_eq!(cfg.trailing_profit_activate_pct, None);
        assert_eq!(cfg.trailing_profit_pullback_pct, None);
        assert!(!cfg.smart_pricing_enabled);
        assert_eq!(cfg.smart_pricing_step_sec, 5);
        assert_eq!(cfg.smart_pricing_max_steps, 2);
        assert!(!cfg.blocked_by_macro_event);
        assert_eq!(cfg.macro_event_reason, None);
    }

    #[test]
    fn macro_event_blocker_skips_entry_cleanly() {
        let expiry = "2026-11-26";
        let start = ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
        let mut cfg = base_cfg();
        cfg.blocked_by_macro_event = true;
        cfg.macro_event_reason = Some("RBI_MPC_DECISION".into());
        let mut k = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        k.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg)));
        emit_chain_and_ticks(&mut k, t0, expiry, 25500.0, 2.0, 0.18, None);
        assert_eq!(k.cache.orders.len(), 0);
    }

    #[test]
    fn bid_ask_guard_blocks_flicker_stop_and_persistence_confirms_real_stop() {
        let expiry = "2026-11-26";
        let start = ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
        let mut cfg = base_cfg();
        cfg.enable_bid_ask_guard = true;
        cfg.stop_loss_confirm_ticks = 3;
        cfg.stop_loss_mult_of_credit = 0.08;
        cfg.max_spot_move_stop_pct = 5.0; // isolate credit stop-loss behavior
        let mut k = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        k.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg)));

        // Enter full 4-leg condor cleanly
        emit_chain_and_ticks(&mut k, t0, expiry, 25500.0, 0.25, 0.16, None);
        emit_chain_and_ticks(&mut k, t0 + NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
        emit_chain_and_ticks(&mut k, t0 + 2 * NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
        assert_eq!(k.cache.open_positions(Some("index_fno")).len(), 4);

        // 1. Wide-spread quote flicker on short CE (LTP stays calm near entry, ask momentarily spikes -> terrible ask-based MTM, spread > 250 bps & > ₹1)
        // BidAskGuard MUST block false stop-loss completely!
        let short_ce = format!("NFO:OPT:NIFTY:{expiry}:25600:CE");
        let t_flicker = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);
        emit_chain_and_ticks(&mut k, t_flicker, expiry, 25500.0, 0.24, 0.16, None);
        let calm_ltp = k.cache.latest_ticks.get(&short_ce).unwrap().ltp;
        k.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t_flicker + NS_PER_SEC,
            instrument_id: short_ce.clone(),
            ltp: calm_ltp,
            bid: FixedPrice::from_inr((calm_ltp.to_inr() - 15.0).max(5.0)),
            ask: FixedPrice::from_inr(calm_ltp.to_inr() + 85.0),
            bid_qty: 650,
            ask_qty: 650,
            volume: 100_000,
            oi: 1_500_000,
            iv: Some(16.0),
            delta: Some(0.18),
        }));
        assert_eq!(k.cache.orders.len(), 4, "BidAskGuard must ignore wide-spread flicker");

        // 2. Real moderate adverse move (breaches 0.25x credit SL while staying well inside RiskEngine 3.0% intraday DD limit)
        // across 2 distinct timestamps (< confirm_ticks=3) -> still NOT stopped!
        let t_move = ist_ymd_hms_to_ns(2026, 11, 25, 10, 15, 0);
        emit_chain_and_ticks(&mut k, t_move, expiry, 25500.0, 0.24, 0.19, None);
        assert_eq!(k.cache.orders.len(), 4, "1st breach tick must not exit yet (halt={:?})", k.risk.halt_reasons);
        emit_chain_and_ticks(&mut k, t_move + 2 * NS_PER_SEC, expiry, 25500.0, 0.24, 0.19, None);
        assert_eq!(k.cache.orders.len(), 4, "2nd breach tick must not exit yet (halt={:?})", k.risk.halt_reasons);

        // 3. 3rd distinct clean breach timestamp -> confirms CREDIT_STOP_LOSS and exits shorts before wings!
        emit_chain_and_ticks(&mut k, t_move + 4 * NS_PER_SEC, expiry, 25500.0, 0.24, 0.19, None);
        assert_eq!(k.cache.orders.len(), 6, "3rd confirmed breach tick must fire short covers");
        emit_chain_and_ticks(&mut k, t_move + 5 * NS_PER_SEC, expiry, 25500.0, 0.24, 0.19, None);
        emit_chain_and_ticks(&mut k, t_move + 6 * NS_PER_SEC, expiry, 25500.0, 0.24, 0.19, None);
        assert_eq!(k.cache.open_positions(Some("index_fno")).len(), 0);
        assert!(k.reconcile_now());
    }

    #[test]
    fn smart_stops_trailing_profit_activates_and_exits_on_pullback() {
        let expiry = "2026-11-26";
        let start = ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
        let mut cfg = base_cfg();
        cfg.enable_bid_ask_guard = true;
        cfg.profit_target_pct_of_credit = 0.85; // high cap so SmartStops triggers first
        cfg.trailing_profit_activate_pct = Some(0.30);
        cfg.trailing_profit_pullback_pct = Some(0.10);
        let mut k = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        k.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg)));

        emit_chain_and_ticks(&mut k, t0, expiry, 25500.0, 0.25, 0.16, None);
        emit_chain_and_ticks(&mut k, t0 + NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
        emit_chain_and_ticks(&mut k, t0 + 2 * NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
        assert_eq!(k.cache.open_positions(Some("index_fno")).len(), 4);

        // Midday decay pushes profit ~55% of credit (arms SmartStops >= 30%, still < 85% hard PT)
        let t_peak = ist_ymd_hms_to_ns(2026, 11, 25, 12, 0, 0);
        emit_chain_and_ticks(&mut k, t_peak, expiry, 25500.0, 0.20, 0.14, None);
        assert_eq!(k.cache.orders.len(), 4, "Peak MTM arms SmartStops without closing yet");

        // IV ticks up -> MTM pulls back > 10% of credit from peak -> SmartStops triggers cleanly!
        let t_pb = ist_ymd_hms_to_ns(2026, 11, 25, 12, 10, 0);
        emit_chain_and_ticks(&mut k, t_pb, expiry, 25500.0, 0.20, 0.155, None);
        assert_eq!(k.cache.orders.len(), 6, "SmartStops must submit short covers on pullback");
        emit_chain_and_ticks(&mut k, t_pb + NS_PER_SEC, expiry, 25500.0, 0.20, 0.155, None);
        emit_chain_and_ticks(&mut k, t_pb + 2 * NS_PER_SEC, expiry, 25500.0, 0.20, 0.155, None);
        let rep = k.report(80);
        assert_eq!(rep.books["index_fno"].open_positions, 0);
        assert!(rep.books["index_fno"].gross_pnl > 0.0);
        assert!(rep.reconcile_clean);
    }

    #[test]
    fn smart_pricing_starts_at_mid_walks_and_preserves_buy_before_sell_invariants() {
        let expiry = "2026-11-26";
        let start = ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
        let mut cfg = base_cfg();
        cfg.smart_pricing_enabled = true;
        cfg.smart_pricing_step_sec = 5;
        cfg.smart_pricing_max_steps = 2; // 3 price levels (mid -> 50% -> natural) => max 12 orders across 4 legs <= 15 OPM SEBI cap
        cfg.wing_fill_timeout_sec = 25;
        let mut k = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        k.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg)));

        // Step 0: submits ONLY 2 protective BUY wings priced near mid (< ask), zero SELL legs!
        emit_chain_and_ticks(&mut k, t0, expiry, 25500.0, 0.25, 0.16, None);
        assert_eq!(k.cache.orders.len(), 2);
        assert!(k.cache.orders.values().all(|o| o.side == Side::Buy));
        for o in k.cache.orders.values() {
            let tk = k.cache.latest_ticks.get(&o.instrument_id).unwrap();
            assert!(
                o.limit_price < tk.ask && o.limit_price >= tk.bid,
                "SmartPricing BUY step 0 should rest inside spread: limit={} bid={} ask={}",
                o.limit_price,
                tk.bid,
                tk.ask
            );
        }

        // Advance time in 6-second increments so SmartPricing walks BUY wings to natural -> fills -> releases SELL shorts -> walks SELL shorts -> fills!
        for step_idx in 1..=10 {
            emit_chain_and_ticks(
                &mut k,
                t0 + step_idx * 6 * NS_PER_SEC,
                expiry,
                25500.0,
                0.25,
                0.16,
                None,
            );
            if k.cache.open_positions(Some("index_fno")).len() == 4 {
                break;
            }
        }
        assert_eq!(k.cache.open_positions(Some("index_fno")).len(), 4);
        // Verify BUY-before-SELL chronological fill invariant!
        assert_eq!(k.cache.fills[0].side, Side::Buy);
        assert_eq!(k.cache.fills[1].side, Side::Buy);
        assert_eq!(k.cache.fills[2].side, Side::Sell);
        assert_eq!(k.cache.fills[3].side, Side::Sell);

        // Profit target exit via SmartPricing walks shorts -> fills -> walks wings -> 100% flat!
        let t_decay = ist_ymd_hms_to_ns(2026, 11, 25, 13, 0, 0);
        for step_idx in 0..=10 {
            emit_chain_and_ticks(
                &mut k,
                t_decay + step_idx * 6 * NS_PER_SEC,
                expiry,
                25500.0,
                0.08,
                0.095,
                None,
            );
            if k.cache.open_positions(Some("index_fno")).is_empty() {
                break;
            }
        }
        let rep = k.report(120);
        assert_eq!(rep.books["index_fno"].open_positions, 0);
        assert_eq!(rep.books["index_fno"].fills_count, 8);
        assert!(rep.books["index_fno"].net_pnl > 0.0);
        assert!(rep.reconcile_clean);
    }

    #[test]
    fn entry_rejects_mismatched_leg_expiry_and_wide_short_spread_under_one_rupee() {
        // 1. Registered leg has different expiry than snapshot -> must skip entry!
        let snap_expiry = "2026-11-26";
        let wrong_expiry = "2026-12-03";
        let mut reg = nifty_registry(snap_expiry);
        // Corrupt the registered contract metadata for 25600 CE so its expiry mismatches snap.expiry
        let bad_id = format!("NFO:OPT:NIFTY:{snap_expiry}:25600:CE");
        let mut bad_inst = Instrument::index_option("NIFTY", wrong_expiry, 25600.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        bad_inst.canonical_id = bad_id;
        reg.register(bad_inst);

        let start = ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
        let mut k = TradingKernel::new(policy(), start, reg, false, 42);
        k.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(base_cfg())));
        emit_chain_and_ticks(&mut k, t0, snap_expiry, 25500.0, 0.25, 0.16, None);
        assert_eq!(k.cache.orders.len(), 0, "mismatched leg expiry must block entry");

        // 2. Short leg with <= ₹1.00 spread (e.g. bid=4.60, ask=5.40 -> ₹0.80, 800 bps > 250 bps) MUST be rejected!
        let mut k2 = TradingKernel::new(policy(), start, nifty_registry(snap_expiry), false, 42);
        let mut strat = NiftyVrpIronCondorStrategy::new(base_cfg());
        emit_chain_and_ticks(&mut k2, t0, snap_expiry, 25500.0, 0.25, 0.16, None);
        let short_ce = format!("NFO:OPT:NIFTY:{snap_expiry}:25600:CE");
        let long_ce = format!("NFO:OPT:NIFTY:{snap_expiry}:25800:CE");
        for iid in [&short_ce, &long_ce] {
            k2.cache.on_tick(TickEvent {
                ts_event_ns: t0,
                instrument_id: iid.clone(),
                ltp: FixedPrice::from_inr(5.0),
                bid: FixedPrice::from_inr(4.60),
                ask: FixedPrice::from_inr(5.40),
                bid_qty: 650,
                ask_qty: 650,
                volume: 50_000,
                oi: 500_000,
                iv: Some(16.0),
                delta: Some(0.10),
            });
        }
        assert!(
            strat.validate_leg_quote(&short_ce, t0, &k2.cache, false).is_err(),
            "short leg must NOT get <= ₹1.00 wide-spread exception"
        );
        assert!(
            strat.validate_leg_quote(&long_ce, t0, &k2.cache, true).is_ok(),
            "protective long wing keeps <= ₹1.00 absolute spread exception"
        );
        let _ = &mut strat;
    }

    #[test]
    fn smart_pricing_phase_b_aborts_if_live_credit_drops_and_sl_streak_resets_on_bad_quotes() {
        let expiry = "2026-11-26";
        let start = ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);

        // 1. SmartPricing Phase B credit recheck: wings fill, then short bids collapse before Phase B -> ABORT cleanly!
        let mut cfg = base_cfg();
        cfg.smart_pricing_enabled = true;
        cfg.smart_pricing_step_sec = 5;
        cfg.smart_pricing_max_steps = 2;
        cfg.min_net_credit_inr_per_qty = 10.0;
        let mut k = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        k.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg)));

        emit_chain_and_ticks(&mut k, t0, expiry, 25500.0, 0.25, 0.16, None);
        assert_eq!(k.cache.orders.len(), 2);
        // Walk wings to natural and collapse short bids right as wings fill so live short credit < 10
        emit_chain_and_ticks(&mut k, t0 + 6 * NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
        emit_chain_and_ticks(&mut k, t0 + 12 * NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
        // Collapse short option prices before wings fill on next tick
        for sid in [
            format!("NFO:OPT:NIFTY:{expiry}:25600:CE"),
            format!("NFO:OPT:NIFTY:{expiry}:25400:PE"),
        ] {
            k.feed_event(KernelEvent::Tick(TickEvent {
                ts_event_ns: t0 + 13 * NS_PER_SEC,
                instrument_id: sid,
                ltp: FixedPrice::from_inr(5.0),
                bid: FixedPrice::from_inr(4.95),
                ask: FixedPrice::from_inr(5.05),
                bid_qty: 650,
                ask_qty: 650,
                volume: 100_000,
                oi: 1_500_000,
                iv: Some(8.0),
                delta: Some(0.10),
            }));
        }
        // Feed wing ticks to fill the marketable wing buys -> Phase B sees live_credit < 25 -> aborts & unwinds wings!
        for wid in [
            format!("NFO:OPT:NIFTY:{expiry}:25800:CE"),
            format!("NFO:OPT:NIFTY:{expiry}:25200:PE"),
        ] {
            let prev = k.cache.latest_ticks.get(&wid).unwrap().clone();
            let mut nxt = prev;
            nxt.ts_event_ns = t0 + 13 * NS_PER_SEC;
            k.feed_event(KernelEvent::Tick(nxt));
        }
        for wid in [
            format!("NFO:OPT:NIFTY:{expiry}:25800:CE"),
            format!("NFO:OPT:NIFTY:{expiry}:25200:PE"),
        ] {
            let prev = k.cache.latest_ticks.get(&wid).unwrap().clone();
            let mut nxt = prev;
            nxt.ts_event_ns = t0 + 14 * NS_PER_SEC;
            k.feed_event(KernelEvent::Tick(nxt));
        }
        // ZERO short SELL orders ever submitted, and filled wings unwound to flat!
        let opened_shorts = k
            .cache
            .orders
            .values()
            .filter(|o| !o.reduce_only && o.side == Side::Sell)
            .count();
        assert_eq!(opened_shorts, 0, "Phase B must abort without submitting short legs");
        assert_eq!(k.cache.open_positions(Some("index_fno")).len(), 0);
        assert!(k.reconcile_now());

        // 2. sl_breach_streak resets on bad-quote interval: 2 breaches -> wide quote -> 1 breach must NOT trigger SL!
        let mut cfg_sl = base_cfg();
        cfg_sl.enable_bid_ask_guard = true;
        cfg_sl.stop_loss_confirm_ticks = 3;
        cfg_sl.stop_loss_mult_of_credit = 0.08;
        cfg_sl.max_spot_move_stop_pct = 5.0;
        let mut k_sl = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        k_sl.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg_sl)));
        emit_chain_and_ticks(&mut k_sl, t0, expiry, 25500.0, 0.25, 0.16, None);
        emit_chain_and_ticks(&mut k_sl, t0 + NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
        emit_chain_and_ticks(&mut k_sl, t0 + 2 * NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
        assert_eq!(k_sl.cache.open_positions(Some("index_fno")).len(), 4);

        let t_m = ist_ymd_hms_to_ns(2026, 11, 25, 10, 15, 0);
        // 2 clean breach ticks
        emit_chain_and_ticks(&mut k_sl, t_m, expiry, 25500.0, 0.24, 0.19, None);
        emit_chain_and_ticks(&mut k_sl, t_m + 2 * NS_PER_SEC, expiry, 25500.0, 0.24, 0.19, None);
        assert_eq!(k_sl.cache.orders.len(), 4);
        // Bad-quote wide flicker resets sl_breach_streak back to 0!
        let short_ce = format!("NFO:OPT:NIFTY:{expiry}:25600:CE");
        let calm_ltp = k_sl.cache.latest_ticks.get(&short_ce).unwrap().ltp;
        k_sl.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t_m + 3 * NS_PER_SEC,
            instrument_id: short_ce,
            ltp: calm_ltp,
            bid: FixedPrice::from_inr((calm_ltp.to_inr() - 10.0).max(5.0)),
            ask: FixedPrice::from_inr(calm_ltp.to_inr() + 40.0),
            bid_qty: 650,
            ask_qty: 650,
            volume: 100_000,
            oi: 1_500_000,
            iv: Some(19.0),
            delta: Some(0.18),
        }));
        // 1 more clean breach tick -> streak is 1 (NOT 3!), so still NO exit!
        emit_chain_and_ticks(&mut k_sl, t_m + 5 * NS_PER_SEC, expiry, 25500.0, 0.24, 0.19, None);
        assert_eq!(
            k_sl.cache.orders.len(),
            4,
            "non-consecutive breach after unhealthy quote must NOT sum to 3"
        );
    }

    #[test]
    fn smart_walk_steps_does_not_advance_when_replacement_is_rejected() {
        let expiry = "2026-11-26";
        let start = ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
        let mut cfg = base_cfg();
        cfg.smart_pricing_enabled = true;
        cfg.smart_pricing_step_sec = 5;
        cfg.smart_pricing_max_steps = 2;
        let mut k = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        let mut strat = NiftyVrpIronCondorStrategy::new(cfg);

        emit_chain_and_ticks(&mut k, t0, expiry, 25500.0, 0.25, 0.16, None);
        let snap = k
            .cache
            .option_chains
            .get(&("NIFTY".into(), expiry.into()))
            .cloned()
            .unwrap();
        let entry_cmds = strat.on_option_chain(&snap, &k.clock, &k.cache);
        assert_eq!(entry_cmds.len(), 2);
        for cmd in entry_cmds {
            if let StrategyCommand::Order(intent) = cmd {
                k.feed_event(KernelEvent::OrderIntent(intent));
            }
        }
        assert_eq!(k.cache.active_orders(Some("index_fno")).len(), 2);

        // Advance +6s: walk emits Cancel+STEP1, suppose replacement is NOT accepted into cache
        k.clock.advance_to(t0 + 6 * NS_PER_SEC).unwrap();
        let walk1 = strat.walk_smart_pricing_orders(&k.clock, &k.cache, false, "IC_SMART_ENTRY");
        assert_eq!(walk1.len(), 4);
        // Without feeding replacement acceptance, smart_walk_steps must stay at accepted step 0!
        for ord in k.cache.active_orders(Some("index_fno")) {
            assert_eq!(
                strat.smart_walk_steps.get(&ord.instrument_id).copied().unwrap_or(0),
                0,
                "smart_walk_steps must not advance before replacement is accepted"
            );
        }
    }

    #[test]
    fn canonical_vrp_presets_match_python_definitions_and_enforce_monotonic_tightening() {
        let v1 = build_vrp_preset("v1", Some(25500.0), Some(11.0), Some(14.5), false, 1.0).unwrap();
        assert_eq!(v1.underlying, "NIFTY");
        assert_eq!(v1.short_offset_points, 200.0);
        assert_eq!(v1.wing_width_points, 200.0);
        assert_eq!(v1.short_offset_pct, None);
        assert_eq!(v1.max_dte_calendar_days, None);
        assert_eq!(v1.max_atm_iv_pct, 25.0);
        assert_eq!(v1.max_open_gap_pct, 1.25);
        assert_eq!(v1.min_net_credit_inr_per_qty, 12.0);
        assert!(!v1.enable_bid_ask_guard);
        assert!(!v1.smart_pricing_enabled);

        let v2 = build_vrp_preset("v2", Some(25500.0), Some(11.0), Some(14.5), false, 1.0).unwrap();
        assert_eq!(v2.short_offset_points, 200.0);
        assert_eq!(v2.wing_width_points, 250.0);
        assert_eq!(v2.short_offset_pct, Some(0.8));
        assert_eq!(v2.max_dte_calendar_days, Some(0));
        assert_eq!(v2.max_atm_iv_pct, 22.0);
        assert_eq!(v2.max_open_gap_pct, 0.50);
        assert_eq!(v2.min_net_credit_inr_per_qty, 5.0);
        assert!(!v2.enable_bid_ask_guard);
        assert!(!v2.smart_pricing_enabled);

        let v3 =
            build_vrp_preset("v3-smart", Some(25500.0), Some(11.0), Some(14.5), true, 0.5).unwrap();
        assert_eq!(v3.wing_width_points, 250.0);
        assert_eq!(v3.short_offset_pct, Some(0.8));
        assert_eq!(v3.max_dte_calendar_days, Some(0));
        assert_eq!(v3.max_atm_iv_pct, 22.0);
        assert_eq!(v3.max_open_gap_pct, 0.50);
        assert_eq!(v3.min_net_credit_inr_per_qty, 5.0);
        assert!(v3.enable_bid_ask_guard);
        assert_eq!(v3.stop_loss_confirm_ticks, 3);
        assert_eq!(v3.profit_target_pct_of_credit, 0.75);
        assert_eq!(v3.trailing_profit_activate_pct, Some(0.35));
        assert_eq!(v3.trailing_profit_pullback_pct, Some(0.12));
        assert!(v3.smart_pricing_enabled);
        assert_eq!(v3.smart_pricing_step_sec, 5);
        assert_eq!(v3.smart_pricing_max_steps, 2);
        assert_eq!(v3.wing_fill_timeout_sec, 25);
        assert!(v3.blocked_by_macro_event);
        assert_eq!(v3.risk_multiplier, 0.5);

        let v4 =
            build_vrp_preset("v4-kotak-smart", Some(25500.0), Some(11.0), Some(14.5), false, 0.75)
                .unwrap();
        assert_eq!(v4.wing_width_points, v3.wing_width_points);
        assert_eq!(v4.short_offset_pct, v3.short_offset_pct);
        assert_eq!(v4.max_dte_calendar_days, None);
        assert!(v4.project_remaining_variance);
        for frozen in [v1, v2, v3.clone()] {
            assert!(!frozen.project_remaining_variance);
            assert!(serde_json::to_value(frozen).unwrap().get("project_remaining_variance").is_none());
        }
        assert_eq!(v4.max_atm_iv_pct, v3.max_atm_iv_pct);
        assert_eq!(v4.max_open_gap_pct, v3.max_open_gap_pct);
        assert_eq!(v4.min_net_credit_inr_per_qty, v3.min_net_credit_inr_per_qty);
        assert_eq!(v4.enable_bid_ask_guard, v3.enable_bid_ask_guard);
        assert_eq!(v4.stop_loss_confirm_ticks, v3.stop_loss_confirm_ticks);
        assert_eq!(v4.profit_target_pct_of_credit, v3.profit_target_pct_of_credit);
        assert_eq!(v4.trailing_profit_activate_pct, v3.trailing_profit_activate_pct);
        assert_eq!(v4.trailing_profit_pullback_pct, v3.trailing_profit_pullback_pct);
        assert_eq!(v4.smart_pricing_enabled, v3.smart_pricing_enabled);
        assert_eq!(v4.smart_pricing_step_sec, v3.smart_pricing_step_sec);
        assert_eq!(v4.smart_pricing_max_steps, v3.smart_pricing_max_steps);
        assert_eq!(v4.wing_fill_timeout_sec, v3.wing_fill_timeout_sec);
        assert!(!v4.blocked_by_macro_event);
        assert_eq!(v4.risk_multiplier, 0.75);

        // Reject unknown preset, invalid risk_multiplier (> 1.0, < 0.0, NaN), and nonfinite/bad priors
        assert!(build_vrp_preset("v4", None, None, None, false, 1.0).is_err());
        assert!(build_vrp_preset("v5", None, None, None, false, 1.0).is_err());
        assert!(build_vrp_preset("v3-smart", None, None, None, false, 1.01).is_err());
        assert!(build_vrp_preset("v3-smart", None, None, None, false, -0.1).is_err());
        assert!(build_vrp_preset("v3-smart", None, None, None, false, f64::NAN).is_err());
        assert!(build_vrp_preset("v1", Some(f64::INFINITY), None, None, false, 1.0).is_err());
        assert!(build_vrp_preset("v1", Some(-10.0), None, None, false, 1.0).is_err());
        assert!(build_vrp_preset("v1", None, Some(-1.0), None, false, 1.0).is_err());
        assert!(build_vrp_preset("v1", None, None, Some(0.0), false, 1.0).is_err());
    }

    #[test]
    fn fee_profile_policy_switches_between_kotak_zero_and_zerodha_20() {
        let run_condor = |fee_profile: crate::costs::FeeProfile| {
            let expiry = "2026-11-26";
            let start = ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
            let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
            let t_decay = ist_ymd_hms_to_ns(2026, 11, 25, 13, 0, 0);
            let mut pol = policy();
            pol.planned_fee_profile = fee_profile;
            let mut k = TradingKernel::new(pol, start, nifty_registry(expiry), false, 42);
            k.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(base_cfg())));
            for i in 0..3 {
                emit_chain_and_ticks(&mut k, t0 + i * NS_PER_SEC, expiry, 25500.0, 0.25, 0.16, None);
            }
            for i in 0..3 {
                emit_chain_and_ticks(
                    &mut k,
                    t_decay + i * NS_PER_SEC,
                    expiry,
                    25500.0,
                    0.08,
                    0.095,
                    None,
                );
            }
            let rep = k.report(100);
            let fno = &rep.books["index_fno"];
            assert_eq!(fno.open_positions, 0);
            assert_eq!(fno.fills_count, 8);
            assert!(rep.reconcile_clean);
            fno.clone()
        };

        let fno_k = run_condor(crate::costs::FeeProfile::KotakApiZero);
        let fno_z = run_condor(crate::costs::FeeProfile::Zerodha20);
        assert!((fno_k.gross_pnl - fno_z.gross_pnl).abs() < 1e-9);
        assert!((fno_k.total_slippage - fno_z.total_slippage).abs() < 1e-9);
        let fee_diff = fno_z.total_fees - fno_k.total_fees;
        assert!(
            (fee_diff - 188.80).abs() < 0.05,
            "expected 8x Rs20 + 18% GST brokerage delta (~188.80), got {fee_diff} (z={}, k={})",
            fno_z.total_fees,
            fno_k.total_fees
        );
        assert!(((fno_k.net_pnl - fno_z.net_pnl) - fee_diff).abs() < 0.05);
    }

    #[test]
    fn projected_variance_uses_only_observed_same_session_returns_and_floors_at_trailing_rv() {
        let day = "2026-11-30";
        let open = ist_ymd_hms_to_ns(2026, 11, 30, 9, 15, 0);
        let minute = 60 * NS_PER_SEC;
        let as_of = open + 4 * minute;
        let cfg = build_vrp_preset("v4-kotak-smart", None, Some(12.0), None, false, 1.0).unwrap();
        let mut strat = NiftyVrpIronCondorStrategy::new(cfg);
        strat.update_spot(open - minute, 24000.0);
        for i in 0..=4 {
            strat.update_spot(open + i * minute, 25500.0);
        }
        strat.update_spot(as_of + minute, 26000.0);

        assert_eq!(strat.reference_rv_pct(day, as_of - minute), None);
        assert_eq!(strat.reference_rv_pct(day, as_of), Some(12.0));
        assert!(strat.reference_rv_pct(day, as_of + minute).unwrap() > 30.0);

        strat.cfg.trailing_rv_pct = None;
        assert_eq!(strat.reference_rv_pct(day, as_of), Some(0.0));
    }

    #[test]
    fn projected_variance_fails_closed_on_spot_coverage_gap() {
        let day = "2026-11-30";
        let open = ist_ymd_hms_to_ns(2026, 11, 30, 9, 15, 0);
        let minute = 60 * NS_PER_SEC;
        let cfg = build_vrp_preset("v4-kotak-smart", None, Some(12.0), None, false, 1.0).unwrap();
        let mut strat = NiftyVrpIronCondorStrategy::new(cfg);
        // 2 samples, then a 20-minute blackout gap (> 3 min max), then 3 samples.
        strat.update_spot(open, 25500.0);
        strat.update_spot(open + minute, 25505.0);
        strat.update_spot(open + 21 * minute, 25510.0);
        strat.update_spot(open + 22 * minute, 25512.0);
        strat.update_spot(open + 23 * minute, 25515.0);

        assert_eq!(
            strat.reference_rv_pct(day, open + 23 * minute),
            None,
            "projected variance must fail closed across >3-minute feed coverage gaps"
        );
    }

    #[test]
    fn v4_kotak_smart_enters_non_expiry_1dte_where_v3_smart_abstains() {
        // Non-expiry 1-DTE session (Monday 2026-11-30 ahead of Tuesday 2026-12-01 expiry)
        // under UNCHANGED config/policy.json (1.5% per-trade risk, Rs 3L net delta cap, Kotak zero brokerage).
        let expiry = "2026-12-01";
        let start = ist_ymd_hms_to_ns(2026, 11, 30, 9, 15, 0);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 30, 9, 30, 0);

        let cfg_v3 =
            build_vrp_preset("v3-smart", Some(25500.0), Some(11.0), Some(14.5), false, 1.0)
                .unwrap();
        let cfg_v4 =
            build_vrp_preset("v4-kotak-smart", Some(25500.0), Some(11.0), Some(14.5), false, 1.0)
                .unwrap();

        let mut k3 = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        k3.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg_v3)));
        emit_chain_and_ticks(&mut k3, t0, expiry, 25500.0, 1.0, 0.145, None);
        assert_eq!(k3.cache.orders.len(), 0, "v3-smart must abstain at 1 DTE");

        let mut legacy_cfg = cfg_v4.clone();
        legacy_cfg.project_remaining_variance = false;
        let mut legacy = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        legacy.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(legacy_cfg)));
        let mut k4 = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        k4.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg_v4)));
        // A choppy but tight opening range. Extrapolating its pace all day blocks entry.
        for minute in 0..15 {
            let ts = start + minute * 60 * NS_PER_SEC;
            let spot = 25500.0 + (minute % 2) as f64 * 20.0;
            emit_chain_and_ticks(&mut legacy, ts, expiry, spot, 1.0, 0.145, None);
            emit_chain_and_ticks(&mut k4, ts, expiry, spot, 1.0, 0.145, None);
        }
        emit_chain_and_ticks(&mut legacy, t0, expiry, 25500.0, 1.0, 0.145, None);
        assert!(legacy.cache.orders.is_empty());
        for step_idx in 0..=10 {
            emit_chain_and_ticks(
                &mut k4,
                t0 + step_idx * 6 * NS_PER_SEC,
                expiry,
                25500.0,
                1.0,
                0.145,
                None,
            );
            if k4.cache.open_positions(Some("index_fno")).len() == 4 {
                break;
            }
        }
        assert_eq!(k4.cache.open_positions(Some("index_fno")).len(), 4);
        assert_eq!(k4.cache.position("index_fno", "NFO:OPT:NIFTY:2026-12-01:25700:CE").net_qty, -65);
        assert_eq!(k4.cache.position("index_fno", "NFO:OPT:NIFTY:2026-12-01:25950:CE").net_qty, 65);
        assert_eq!(k4.cache.position("index_fno", "NFO:OPT:NIFTY:2026-12-01:25300:PE").net_qty, -65);
        assert_eq!(k4.cache.position("index_fno", "NFO:OPT:NIFTY:2026-12-01:25050:PE").net_qty, 65);

        // Exit cleanly via 15:05 IST time exit with SmartPricing & zero-brokerage Kotak fees
        let t_exit = ist_ymd_hms_to_ns(2026, 11, 30, 15, 5, 0);
        for step_idx in 0..=10 {
            emit_chain_and_ticks(
                &mut k4,
                t_exit + step_idx * 6 * NS_PER_SEC,
                expiry,
                25500.0,
                0.75,
                0.145,
                None,
            );
            if k4.cache.open_positions(Some("index_fno")).is_empty() {
                break;
            }
        }
        let rep = k4.report(120);
        assert_eq!(rep.books["index_fno"].open_positions, 0);
        assert_eq!(rep.books["index_fno"].fills_count, 8);
        assert_eq!(k4.venue.fee_profile(), crate::costs::FeeProfile::KotakApiZero);
        assert!(
            rep.books["index_fno"].total_fees > 0.0 && rep.books["index_fno"].total_fees < 60.0,
            "expected statutory-only Kotak zero-brokerage fees in (0, 60), got {}",
            rep.books["index_fno"].total_fees
        );
        assert!(rep.reconcile_clean);
    }

    #[test]
    fn v4_kotak_smart_respects_unchanged_risk_firewall_on_high_premium_4dte() {
        // At 4 DTE with 16% IV under unchanged config/policy.json (1.5% = Rs 1,500 per-trade risk limit),
        // protective long wings alone exceed Rs 1,500 risk; RiskEngine must reject and keep book safely flat.
        let expiry = "2026-12-01";
        let start = ist_ymd_hms_to_ns(2026, 11, 27, 9, 15, 0);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 27, 9, 30, 0);

        let cfg_v4 =
            build_vrp_preset("v4-kotak-smart", Some(25500.0), Some(11.0), Some(15.0), false, 1.0)
                .unwrap();
        let mut k4 = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        k4.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg_v4)));
        for minute in 0..15 {
            let ts = start + minute * 60 * NS_PER_SEC;
            emit_chain_and_ticks(&mut k4, ts, expiry, 25500.0, 4.0, 0.16, None);
        }
        for step_idx in 0..=4 {
            emit_chain_and_ticks(
                &mut k4,
                t0 + step_idx * 6 * NS_PER_SEC,
                expiry,
                25500.0,
                4.0,
                0.16,
                None,
            );
        }
        assert!(k4.cache.orders.values().any(|order| matches!(
            &order.state,
            crate::orders::OrderState::RiskRejected { reason, .. }
                if reason.starts_with("MAX_RISK_PER_TRADE_EXCEEDED")
        )));
        let rep = k4.report(120);
        assert_eq!(rep.books["index_fno"].open_positions, 0);
        assert_eq!(rep.books["index_fno"].fills_count, 0);
        assert!(rep.reconcile_clean);
    }

    #[test]
    fn all_dte_presets_reject_expired_and_malformed_expiry_dates() {
        let start = ist_ymd_hms_to_ns(2026, 11, 30, 9, 15, 0);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 30, 9, 30, 0);

        for preset in ["v1", "v4-kotak-smart"] {
            for bad_expiry in [
                "2026-11-27",
                "not-a-date",
                "2026-12-1",
                "+2026-12-01",
                "2147483647-12-01",
                "9999-12-01",
            ] {
                let cfg = build_vrp_preset(preset, Some(25500.0), Some(11.0), Some(14.5), false, 1.0)
                    .unwrap();
                let mut k = TradingKernel::new(policy(), start, nifty_registry(bad_expiry), false, 42);
                k.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg)));
                for step_idx in 0..=4 {
                    emit_chain_and_ticks(
                        &mut k,
                        t0 + step_idx * 6 * NS_PER_SEC,
                        bad_expiry,
                        25500.0,
                        1.0,
                        0.145,
                        None,
                    );
                }
                assert_eq!(
                    k.cache.orders.len(),
                    0,
                    "{preset} must reject expiry={bad_expiry}"
                );
                assert_eq!(k.cache.fills.len(), 0);
            }
        }
    }

    #[test]
    fn order_smart_step_preserves_step_across_reprice_suffix() {
        assert_eq!(
            NiftyVrpIronCondorStrategy::order_smart_step("VRP_SMART_COVER:STEP2"),
            2
        );
        assert_eq!(
            NiftyVrpIronCondorStrategy::order_smart_step("VRP_SMART_COVER:STEP2:REPRICE"),
            2
        );
        assert_eq!(
            NiftyVrpIronCondorStrategy::order_smart_step("VRP_SMART_RELEASE:STEP1:REPRICE"),
            1
        );
        assert_eq!(
            NiftyVrpIronCondorStrategy::order_smart_step("VRP_COVER_SHORT:TIME_EXIT"),
            0
        );
    }

    #[test]
    fn smart_limit_price_rounds_inward_inside_fat_finger_collar_on_cheap_wings() {
        let expiry = "2026-12-01";
        let start = ist_ymd_hms_to_ns(2026, 12, 1, 9, 15, 0);
        let cfg = build_vrp_preset("v4-kotak-smart", None, Some(12.0), None, false, 1.0).unwrap();
        let strat = NiftyVrpIronCondorStrategy::new(cfg);
        let mut k = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        let iid = "NFO:OPT:NIFTY:2026-12-01:25950:CE".to_string();
        k.cache.latest_ticks.insert(
            iid.clone(),
            TickEvent {
                ts_event_ns: start + 60 * NS_PER_SEC,
                instrument_id: iid.clone(),
                ltp: FixedPrice::from_inr(1.55),
                bid: FixedPrice::from_inr(1.50),
                ask: FixedPrice::from_inr(1.60),
                bid_qty: 650,
                ask_qty: 650,
                volume: 1000,
                oi: 100_000,
                iv: Some(18.0),
                delta: Some(0.05),
            },
        );
        // Sell at bid=1.50/ask=1.60: must round DOWN to 1.50 (0% dev <= 3% collar, not 1.55 = 3.33%)
        let sell_px = strat.smart_limit_price(&iid, Side::Sell, 0, &k.cache);
        assert_eq!(sell_px, FixedPrice::from_inr(1.50));
        // Buy at bid=1.50/ask=1.60: must round UP to 1.60 (0% dev <= 3% collar, not 1.55 = 3.125%)
        let buy_px = strat.smart_limit_price(&iid, Side::Buy, 0, &k.cache);
        assert_eq!(buy_px, FixedPrice::from_inr(1.60));
    }

    #[test]
    fn smart_pricing_phase_a_aborts_immediately_on_sibling_rejection() {
        let expiry = "2026-11-26";
        let start = ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
        let mut cfg = base_cfg();
        cfg.smart_pricing_enabled = true;
        cfg.smart_pricing_step_sec = 5;
        cfg.smart_pricing_max_steps = 2;
        let mut k = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        let mut strat = NiftyVrpIronCondorStrategy::new(cfg);

        emit_chain_and_ticks(&mut k, t0, expiry, 25500.0, 0.25, 0.16, None);
        let snap = k
            .cache
            .option_chains
            .get(&("NIFTY".into(), expiry.into()))
            .cloned()
            .unwrap();
        let entry_cmds = strat.on_option_chain(&snap, &k.clock, &k.cache);
        assert_eq!(entry_cmds.len(), 2);
        // Accept ONLY the first wing into kernel cache (simulate second wing RiskRejected)
        if let StrategyCommand::Order(intent) = entry_cmds.into_iter().next().unwrap() {
            k.feed_event(KernelEvent::OrderIntent(intent));
        }
        assert_eq!(k.cache.active_orders(Some("index_fno")).len(), 1);

        // Next tick must immediately abort & cancel the orphan wing instead of walking/filling it
        k.clock.advance_to(t0 + NS_PER_SEC).unwrap();
        let abort_cmds = strat.manage_open_lifecycle(&k.clock, &k.cache);
        assert!(
            abort_cmds
                .iter()
                .any(|c| matches!(c, StrategyCommand::Cancel { .. })),
            "orphan Phase A wing must be cancelled immediately on sibling rejection"
        );
        assert_eq!(
            strat.last_exit_reason(),
            Some("SMART_PHASE_A_SIBLING_REJECTED_ABORT")
        );
    }

    #[test]
    fn projected_variance_rejects_opening_and_trailing_blackouts_and_ignores_pre_open_ticks() {
        let day = "2026-11-30";
        let open = ist_ymd_hms_to_ns(2026, 11, 30, 9, 15, 0);
        let minute = 60 * NS_PER_SEC;
        let cfg = build_vrp_preset("v4-kotak-smart", None, Some(12.0), None, false, 1.0).unwrap();
        let mut strat = NiftyVrpIronCondorStrategy::new(cfg);

        // Pre-09:15 tick must be ignored completely (must not latch open_spot)
        strat.update_spot(open - 30 * NS_PER_SEC, 24000.0);
        assert_eq!(strat.open_spot, None);

        // Late-start feed at 09:26 (11-min opening blackout > 3-min limit) must fail closed
        for i in 11..=16 {
            strat.update_spot(open + i * minute, 25500.0 + i as f64);
        }
        assert_eq!(strat.reference_rv_pct(day, open + 16 * minute), None);

        // Normal start at 09:15..09:20, but evaluated at 09:25 (5-min trailing blackout > 3-min limit)
        let mut strat2 = NiftyVrpIronCondorStrategy::new(
            build_vrp_preset("v4-kotak-smart", None, Some(12.0), None, false, 1.0).unwrap(),
        );
        for i in 0..=5 {
            strat2.update_spot(open + i * minute, 25500.0);
        }
        assert_eq!(strat2.reference_rv_pct(day, open + 5 * minute), Some(12.0));
        assert_eq!(strat2.reference_rv_pct(day, open + 10 * minute), None);
    }

    #[test]
    fn replay_report_captures_skip_counts_and_risk_rejections() {
        // 1. Skip reason counts & last_skip_reason surface on ReplayReport
        let t0 = ist_ymd_hms_to_ns(2026, 11, 27, 9, 30, 0);
        let mut k_skip = TradingKernel::new(policy(), t0, nifty_registry("2026-12-01"), false, 42);
        let cfg_0dte =
            build_vrp_preset("v2", Some(25500.0), Some(12.0), None, false, 1.0).unwrap();
        k_skip.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg_0dte)));
        emit_chain_and_ticks(&mut k_skip, t0, "2026-12-01", 25500.0, 4.0, 0.18, None);
        emit_chain_and_ticks(
            &mut k_skip,
            t0 + 60 * NS_PER_SEC,
            "2026-12-01",
            25500.0,
            4.0,
            0.18,
            None,
        );
        let rep_skip = k_skip.report(2);
        assert_eq!(rep_skip.orders_total, 0);
        assert_eq!(rep_skip.skip_reason_counts.get("DTE_OUT_OF_RANGE"), Some(&2));
        assert_eq!(
            rep_skip.last_skip_reason.as_deref(),
            Some("DTE_OUT_OF_RANGE(dte=4,max=0)")
        );
        assert!(rep_skip.risk_rejections.is_empty());
        assert_eq!(rep_skip.last_risk_rejection, None);

        // 2. Risk rejections surface on ReplayReport even with record_wal = false
        //    (tight delta cap triggers MAX_NET_DELTA_NOTIONAL_EXCEEDED on a solo directional order).
        let t_exp = ist_ymd_hms_to_ns(2026, 11, 28, 9, 30, 0);
        let mut tight_pol = policy();
        tight_pol
            .books
            .get_mut("index_fno")
            .unwrap()
            .max_net_delta_notional_inr = Some(10_000.0);
        let mut k_rej =
            TradingKernel::new(tight_pol, t_exp, nifty_registry("2026-12-01"), false, 42);
        emit_chain_and_ticks(&mut k_rej, t_exp, "2026-12-01", 25500.0, 3.0, 0.20, None);
        k_rej.feed_event(KernelEvent::OrderIntent(OrderIntentCommand {
            ts_ns: t_exp,
            strategy_id: "solo_test".into(),
            instrument_id: "NFO:OPT:NIFTY:2026-12-01:25900:CE".into(),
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
            tag: "SOLO_DELTA_TEST".into(),
        }));
        let rep_rej = k_rej.report(1);
        assert!(
            rep_rej
                .risk_rejections
                .get("MAX_NET_DELTA_NOTIONAL_EXCEEDED")
                .copied()
                .unwrap_or(0)
                >= 1,
            "expected MAX_NET_DELTA_NOTIONAL_EXCEEDED count, got {:?} (skip={:?})",
            rep_rej.risk_rejections,
            rep_rej.last_skip_reason
        );
        assert!(
            rep_rej
                .last_risk_rejection
                .as_deref()
                .unwrap_or("")
                .starts_with("MAX_NET_DELTA_NOTIONAL_EXCEEDED")
        );
    }

    #[test]
    fn zero_dte_uses_india_vix_regime_gate_while_blocking_high_vix() {
        let expiry = "2026-12-01";
        let start = ist_ymd_hms_to_ns(2026, 12, 1, 9, 15, 0);
        let t0 = ist_ymd_hms_to_ns(2026, 12, 1, 9, 30, 0);

        // Calm India VIX (16.0 <= 22.0) overrides inflated 0-DTE option BS IV (28.0%) on regime gate
        let mut k_calm = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        let cfg_v2 = build_vrp_preset("v2", Some(25500.0), Some(14.0), None, false, 1.0).unwrap();
        k_calm.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg_v2.clone())));
        k_calm.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t0 - NS_PER_SEC,
            instrument_id: "NSE:IDX:INDIAVIX".into(),
            ltp: FixedPrice::from_inr(16.0),
            bid: FixedPrice::ZERO,
            ask: FixedPrice::ZERO,
            bid_qty: 0,
            ask_qty: 0,
            volume: 0,
            oi: 0,
            iv: None,
            delta: None,
        }));
        emit_chain_and_ticks(&mut k_calm, t0, expiry, 25500.0, 0.25, 0.28, None);
        emit_chain_and_ticks(&mut k_calm, t0 + NS_PER_SEC, expiry, 25500.0, 0.25, 0.28, None);
        emit_chain_and_ticks(&mut k_calm, t0 + 2 * NS_PER_SEC, expiry, 25500.0, 0.25, 0.28, None);
        assert_eq!(
            k_calm.cache.open_positions(Some("index_fno")).len(),
            4,
            "v2 must enter 0-DTE condor when live India VIX=16.0 despite 28% 0-DTE ATM IV"
        );

        // Panicked India VIX (24.5 > 22.0) MUST block even when option ATM IV is below 22%
        let mut k_panic = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
        k_panic.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg_v2)));
        k_panic.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t0 - NS_PER_SEC,
            instrument_id: "NSE:IDX:INDIAVIX".into(),
            ltp: FixedPrice::from_inr(24.5),
            bid: FixedPrice::ZERO,
            ask: FixedPrice::ZERO,
            bid_qty: 0,
            ask_qty: 0,
            volume: 0,
            oi: 0,
            iv: None,
            delta: None,
        }));
        emit_chain_and_ticks(&mut k_panic, t0, expiry, 25500.0, 0.25, 0.19, None);
        let rep = k_panic.report(2);
        assert_eq!(rep.orders_total, 0);
        assert_eq!(rep.skip_reason_counts.get("IV_OUT_OF_RANGE"), Some(&1));
        assert!(
            rep.last_skip_reason
                .as_deref()
                .unwrap_or("")
                .contains("24.50%"),
            "got {:?}",
            rep.last_skip_reason
        );
    }

    #[test]
    fn paired_condor_passes_delta_cap_while_solo_and_same_right_orders_remain_blocked() {
        // 1-DTE high-IV session where each short leg alone has > Rs 3L delta notional
        // and > Rs 3,000 uncapped credit stop, yet the paired Iron Condor is delta-neutral
        // and respects the Rs 2,400 capped condor stop (Rs 1,200/leg <= Rs 1,500 limit).
        let expiry = "2026-12-01";
        let start = ist_ymd_hms_to_ns(2026, 11, 30, 9, 15, 0);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 30, 9, 30, 0);

        for preset in ["v1", "v4-kotak-smart"] {
            let mut k = TradingKernel::new(policy(), start, nifty_registry(expiry), false, 42);
            let cfg = build_vrp_preset(
                preset,
                Some(25500.0),
                Some(12.0),
                Some(16.5),
                false,
                1.0,
            )
            .unwrap();
            k.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg)));
            for minute in 0..=15 {
                let ts = start + minute * 60 * NS_PER_SEC;
                emit_chain_and_ticks(&mut k, ts, expiry, 25500.0, 1.0, 0.21, None);
            }
            for step in 1..=12 {
                emit_chain_and_ticks(
                    &mut k,
                    t0 + step * 5 * NS_PER_SEC,
                    expiry,
                    25500.0,
                    1.0,
                    0.21,
                    None,
                );
                if k.cache.open_positions(Some("index_fno")).len() == 4 {
                    break;
                }
            }
            let rep = k.report(30);
            assert_eq!(
                k.cache.open_positions(Some("index_fno")).len(),
                4,
                "{preset} must enter all 4 legs on 1-DTE paired condor; rej={:?} last_rej={:?} skip={:?}",
                rep.risk_rejections,
                rep.last_risk_rejection,
                rep.last_skip_reason
            );
            assert!(rep.risk_rejections.is_empty(), "{preset} unexpected rej: {:?}", rep.risk_rejections);
        }

        // Bundling TWO same-right CE legs must NOT bypass MAX_NET_DELTA_NOTIONAL_EXCEEDED!
        let mut k_same = TradingKernel::new(policy(), t0, nifty_registry(expiry), false, 42);
        emit_chain_and_ticks(&mut k_same, t0, expiry, 25500.0, 1.0, 0.21, None);
        let same_right_pair = vec![
            OrderIntentCommand {
                ts_ns: t0,
                strategy_id: "bad_pair".into(),
                instrument_id: "NFO:OPT:NIFTY:2026-12-01:25700:CE".into(),
                side: Side::Buy,
                qty: 65,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: Some(FixedPrice::from_inr(1.0)),
                reduce_only: false,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: "SAME_RIGHT_1".into(),
            },
            OrderIntentCommand {
                ts_ns: t0,
                strategy_id: "bad_pair".into(),
                instrument_id: "NFO:OPT:NIFTY:2026-12-01:25750:CE".into(),
                side: Side::Buy,
                qty: 65,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: Some(FixedPrice::from_inr(1.0)),
                reduce_only: false,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: "SAME_RIGHT_2".into(),
            },
        ];
        assert!(
            !crate::oms::ExecutionEngine::is_paired_opposite_right_option_batch(
                &same_right_pair,
                &k_same.cache
            )
        );
        let mut out = Vec::new();
        let (_cids, ok) = k_same.oms.on_paired_order_intents(
            &same_right_pair,
            &k_same.clock,
            &mut k_same.cache,
            &mut k_same.risk,
            &mut k_same.venue,
            &mut out,
        );
        assert!(!ok);
        assert!(out.iter().any(|ev| matches!(
            ev,
            KernelEvent::RiskDecision { approved: false, reason, .. }
                if reason.starts_with("MAX_NET_DELTA_NOTIONAL_EXCEEDED")
        )));
    }
}
