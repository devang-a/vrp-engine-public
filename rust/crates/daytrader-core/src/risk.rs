//! Synchronous Pre-Trade Risk Firewall, SEBI April 2026 Compliance Guards, and Drop-Copy Reconciler.

use crate::cache::{Position, StateCache};
use crate::clock::{ns_to_ist_date, parse_ymd, SimClock, NS_PER_SEC};
use crate::costs::{estimate_required_margin, FeeProfile};
use crate::events::OrderIntentCommand;
use crate::greeks::black76_greeks;
use crate::instruments::{Instrument, ProductType, Segment, Side};
use crate::money::{FixedPrice, RoundDir};
use crate::orders::OrderType;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookPolicy {
    pub initial_capital_inr: f64,
    pub max_leverage: f64,
    pub max_risk_per_trade_pct: f64,
    pub daily_loss_limit_pct: f64,
    pub intraday_trailing_dd_limit_pct: f64,
    pub max_open_positions: usize,
    #[serde(default)]
    pub max_single_position_notional_pct: Option<f64>,
    #[serde(default)]
    pub max_net_delta_notional_inr: Option<f64>,
    #[serde(default = "default_true")]
    pub require_defined_risk_hedges_for_shorts: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SebiSessionPolicy {
    pub max_orders_per_second: usize,
    pub max_orders_per_minute: usize,
    pub fat_finger_price_collar_pct: f64,
    pub market_protection_bps: HashMap<String, i64>,
    pub entry_start_ist: String,
    pub no_new_entries_ist: String,
    pub hard_flatten_ist: String,
    pub max_consecutive_reconcile_mismatches: usize,
    #[serde(default = "default_stale_seconds")]
    pub stale_feed_timeout_sec: f64,
}

fn default_stale_seconds() -> f64 { 10.0 }

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SimulationPolicy {
    /// Research mode: fill prior orders at the next observed close, never an
    /// earlier open inside the bar that contains their eligibility timestamp.
    #[serde(default)]
    pub conservative_bar_fills: bool,
    pub base_latency_ms: i64,
    pub latency_jitter_ms: i64,
    pub max_bar_volume_participation: f64,
    pub default_equity_half_spread_bps: f64,
    pub default_option_half_spread_bps: f64,
    pub impact_bps_per_pct_bar_vol: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Policy {
    pub version: u32,
    pub mode: String,
    pub live_execution_enabled: bool,
    #[serde(default)]
    pub planned_fee_profile: FeeProfile,
    pub books: BTreeMap<String, BookPolicy>,
    pub sebi_and_session: SebiSessionPolicy,
    pub simulation: SimulationPolicy,
}

impl Policy {
    /// Enforce all SEBI April 2026 & paper-only safety invariants shared across
    /// `Policy::from_json_str`, `SessionSpec::policy`, and all executable `daytrader-cli` paths.
    pub fn validate_paper_execution(&self) -> Result<(), String> {
        if self.mode != "paper_only" {
            return Err(format!(
                "Safety guard: mode must be 'paper_only' (got '{}')",
                self.mode
            ));
        }
        if self.live_execution_enabled {
            return Err(
                "Safety guard: live_execution_enabled=true is blocked in paper core.".into(),
            );
        }

        let sebi = &self.sebi_and_session;
        if !(1..=8).contains(&sebi.max_orders_per_second) {
            return Err(format!(
                "Safety guard: max_orders_per_second must be in 1..=8 (got {})",
                sebi.max_orders_per_second
            ));
        }
        if sebi.max_orders_per_minute == 0 {
            return Err("Safety guard: max_orders_per_minute must be >= 1".into());
        }
        if sebi.no_new_entries_ist != "15:10:00" {
            return Err(format!(
                "Safety guard: no_new_entries_ist must be '15:10:00' (got '{}')",
                sebi.no_new_entries_ist
            ));
        }
        if sebi.hard_flatten_ist != "15:12:00" {
            return Err(format!(
                "Safety guard: hard_flatten_ist must be '15:12:00' (got '{}')",
                sebi.hard_flatten_ist
            ));
        }
        let is_strict_hms = |s: &str| -> bool {
            let b = s.as_bytes();
            b.len() == 8
                && b[2] == b':'
                && b[5] == b':'
                && b[0].is_ascii_digit()
                && b[1].is_ascii_digit()
                && b[3].is_ascii_digit()
                && b[4].is_ascii_digit()
                && b[6].is_ascii_digit()
                && b[7].is_ascii_digit()
                && crate::clock::parse_hms(s).is_some()
        };
        if !is_strict_hms(&sebi.entry_start_ist)
            || sebi.entry_start_ist >= sebi.no_new_entries_ist
        {
            return Err(format!(
                "Safety guard: invalid entry_start_ist '{}' (must be strict HH:MM:SS < 15:10:00)",
                sebi.entry_start_ist
            ));
        }
        if !sebi.fat_finger_price_collar_pct.is_finite()
            || sebi.fat_finger_price_collar_pct <= 0.0
            || sebi.fat_finger_price_collar_pct > 100.0
        {
            return Err(format!(
                "Safety guard: fat_finger_price_collar_pct must be finite and in (0, 100] (got {})",
                sebi.fat_finger_price_collar_pct
            ));
        }
        if !sebi.stale_feed_timeout_sec.is_finite()
            || sebi.stale_feed_timeout_sec <= 0.0
            || sebi.stale_feed_timeout_sec > 10.0
        {
            return Err(format!(
                "Safety guard: stale_feed_timeout_sec must be finite and in (0, 10] (got {})",
                sebi.stale_feed_timeout_sec
            ));
        }
        if sebi.market_protection_bps.is_empty() {
            return Err("Safety guard: market_protection_bps cannot be empty".into());
        }
        for (seg, bps) in &sebi.market_protection_bps {
            if *bps <= 0 || *bps > 10_000 {
                return Err(format!(
                    "Safety guard: market_protection_bps[{seg}] must be in 1..=10000 (got {bps})"
                ));
            }
        }
        if sebi.max_consecutive_reconcile_mismatches == 0 {
            return Err("Safety guard: max_consecutive_reconcile_mismatches must be >= 1".into());
        }

        if self.books.is_empty() {
            return Err("Safety guard: policy must define at least one book".into());
        }
        for (book_name, b) in &self.books {
            if !b.require_defined_risk_hedges_for_shorts {
                return Err(format!(
                    "Safety guard: book '{book_name}' must set require_defined_risk_hedges_for_shorts=true"
                ));
            }
            if !b.initial_capital_inr.is_finite() || b.initial_capital_inr <= 0.0 {
                return Err(format!(
                    "Safety guard: book '{book_name}' initial_capital_inr must be finite and > 0"
                ));
            }
            if !b.max_leverage.is_finite() || !(1.0..=5.0).contains(&b.max_leverage) {
                return Err(format!(
                    "Safety guard: book '{book_name}' max_leverage must be finite and in 1..=5"
                ));
            }
            if !b.max_risk_per_trade_pct.is_finite()
                || b.max_risk_per_trade_pct <= 0.0
                || b.max_risk_per_trade_pct > 100.0
            {
                return Err(format!(
                    "Safety guard: book '{book_name}' max_risk_per_trade_pct must be finite and in (0, 100]"
                ));
            }
            if !b.daily_loss_limit_pct.is_finite()
                || b.daily_loss_limit_pct <= 0.0
                || b.daily_loss_limit_pct > 100.0
            {
                return Err(format!(
                    "Safety guard: book '{book_name}' daily_loss_limit_pct must be finite and in (0, 100]"
                ));
            }
            if !b.intraday_trailing_dd_limit_pct.is_finite()
                || b.intraday_trailing_dd_limit_pct <= 0.0
                || b.intraday_trailing_dd_limit_pct > 100.0
            {
                return Err(format!(
                    "Safety guard: book '{book_name}' intraday_trailing_dd_limit_pct must be finite and in (0, 100]"
                ));
            }
            if b.max_open_positions == 0 {
                return Err(format!(
                    "Safety guard: book '{book_name}' max_open_positions must be >= 1"
                ));
            }
            if let Some(v) = b.max_single_position_notional_pct {
                if !v.is_finite() || v <= 0.0 {
                    return Err(format!(
                        "Safety guard: book '{book_name}' max_single_position_notional_pct must be finite and > 0"
                    ));
                }
            }
            if let Some(v) = b.max_net_delta_notional_inr {
                if !v.is_finite() || v <= 0.0 {
                    return Err(format!(
                        "Safety guard: book '{book_name}' max_net_delta_notional_inr must be finite and > 0"
                    ));
                }
            }
        }

        let sim = &self.simulation;
        const MAX_SIM_LATENCY_MS: i64 = 60_000;
        if sim.base_latency_ms < 0
            || sim.base_latency_ms > MAX_SIM_LATENCY_MS
            || sim.latency_jitter_ms < 0
            || sim.latency_jitter_ms > MAX_SIM_LATENCY_MS
        {
            return Err(format!(
                "Safety guard: simulation latency parameters must be in 0..={MAX_SIM_LATENCY_MS} ms (got base={}, jitter={})",
                sim.base_latency_ms, sim.latency_jitter_ms
            ));
        }
        if !sim.max_bar_volume_participation.is_finite()
            || sim.max_bar_volume_participation <= 0.0
            || sim.max_bar_volume_participation > 1.0
        {
            return Err(
                "Safety guard: simulation max_bar_volume_participation must be finite and in (0, 1]"
                    .into(),
            );
        }
        if !sim.default_equity_half_spread_bps.is_finite()
            || sim.default_equity_half_spread_bps < 0.0
            || !sim.default_option_half_spread_bps.is_finite()
            || sim.default_option_half_spread_bps < 0.0
            || !sim.impact_bps_per_pct_bar_vol.is_finite()
            || sim.impact_bps_per_pct_bar_vol < 0.0
        {
            return Err("Safety guard: simulation spread/impact bps must be finite and >= 0".into());
        }

        Ok(())
    }

    /// Enforce `validate_paper_execution()` AND verify every required execution book exists.
    pub fn validate_required_books(&self, required_books: &[&str]) -> Result<(), String> {
        self.validate_paper_execution()?;
        for &book in required_books {
            if !self.books.contains_key(book) {
                return Err(format!(
                    "Safety guard: required policy book '{book}' is missing"
                ));
            }
        }
        Ok(())
    }

    pub fn from_json_str(raw: &str) -> Result<Self, String> {
        let p: Policy =
            serde_json::from_str(raw).map_err(|e| format!("policy parse error: {e}"))?;
        p.validate_paper_execution()?;
        Ok(p)
    }
}

#[derive(Debug, Clone)]
pub struct RiskVerdict {
    pub approved: bool,
    pub reason: String,
    pub approved_limit_price: FixedPrice,
}

#[derive(Debug, Clone)]
pub enum RiskAction {
    KillSwitch {
        scope: String,
        reason: String,
    },
    FlattenAll {
        book: Option<String>,
        reason: String,
    },
}

pub struct RiskEngine {
    pub policy: Policy,
    pub global_halted: bool,
    pub halted_books: BTreeSet<String>,
    pub halt_reasons: HashMap<String, String>,
    /// Strictly opt-in flag enabled ONLY when a registered strategy explicitly carries defined-risk
    /// NRML IndexOption positions overnight (`today < expiry`). Default: `false`.
    pub allow_nrml_overnight_carry: bool,
    flatten_triggered_date: Option<String>,
    order_ts_sec: VecDeque<i64>,
    order_ts_min: VecDeque<i64>,
}

impl RiskEngine {
    pub fn new(policy: Policy) -> Self {
        Self {
            policy,
            global_halted: false,
            halted_books: BTreeSet::new(),
            halt_reasons: HashMap::new(),
            allow_nrml_overnight_carry: false,
            flatten_triggered_date: None,
            order_ts_sec: VecDeque::new(),
            order_ts_min: VecDeque::new(),
        }
    }

    /// Strict NRML overnight-carry eligibility check.
    ///
    /// Returns `true` ONLY when:
    ///   1. `self.allow_nrml_overnight_carry` is explicitly enabled and neither global nor book kill-switch is active;
    ///   2. The position belongs to `index_fno` (NEVER `equity_mis`) and is an `IndexOption` (`ProductType::Nrml`);
    ///   3. The option has a valid canonical `YYYY-MM-DD` expiry strictly in the future (`today < expiry`, never 0-DTE);
    ///   4. Every open short option on `index_fno` is 100% covered by filled long protective hedges on the same
    ///      `(underlying, expiry, right)`, AND every carried long wing pairs with an open short on the same spread
    ///      (so orphaned partial entries/wings still hard-flatten at `15:12 IST`).
    pub fn can_carry_position_overnight_nrml(
        &self,
        pos: &Position,
        today: &str,
        cache: &StateCache,
    ) -> bool {
        if !self.allow_nrml_overnight_carry
            || self.global_halted
            || self.halted_books.contains(&pos.book)
            || pos.book != "index_fno"
            || pos.net_qty == 0
        {
            return false;
        }
        let Some(inst) = cache.instruments.get(&pos.instrument_id) else {
            return false;
        };
        if inst.segment != Segment::IndexOption || inst.default_product() != ProductType::Nrml {
            return false;
        }
        let Some(exp) = inst.expiry.as_deref() else {
            return false;
        };
        if parse_ymd(today).is_none() || parse_ymd(exp).is_none() || today >= exp {
            return false;
        }
        // Check EVERY open position on `index_fno` so partial/unhedged/0-DTE legs cannot carry:
        // - Every open leg must be an NRML IndexOption with valid future expiry (`today < exp`).
        // - Every open SHORT leg must be 100% hedged by filled LONG wings at a different strike on the same spread.
        // - Every open LONG leg must pair with an open SHORT leg at a different strike on the same spread (no orphaned wings).
        let open_fno = cache.open_positions(Some("index_fno"));
        if open_fno.is_empty() {
            return false;
        }
        let mut has_short = false;
        for other in &open_fno {
            let Some(oinst) = cache.instruments.get(&other.instrument_id) else {
                return false;
            };
            if oinst.segment != Segment::IndexOption || oinst.default_product() != ProductType::Nrml
            {
                return false;
            }
            let Some(oexp) = oinst.expiry.as_deref() else {
                return false;
            };
            if parse_ymd(oexp).is_none() || today >= oexp {
                return false;
            }
            if other.net_qty < 0 {
                has_short = true;
                let (olong, oshort) = Self::option_hedge_coverage(oinst, cache);
                if oshort <= 0 || olong < oshort {
                    return false;
                }
            } else if other.net_qty > 0 {
                let Some(okey) = Self::option_spread_key(oinst) else {
                    return false;
                };
                let paired_with_short = open_fno.iter().any(|cand| {
                    cand.net_qty < 0
                        && cache.instruments.get(&cand.instrument_id).is_some_and(|cinst| {
                            Self::option_spread_key(cinst) == Some(okey.clone())
                                && cinst.strike != oinst.strike
                        })
                });
                if !paired_with_short {
                    return false;
                }
            }
        }
        has_short
    }

    /// True if an overnight-carried `index_fno` book has mixed-date marks during the opening
    /// two minutes (`09:15:00..09:17:00 IST`) — i.e., at least one carried leg already ticked on
    /// `today` while another open leg still only carries yesterday's mark timestamp. Prevents
    /// phantom unhedged MTM spikes before all 4 legs receive their first Day-2 tick (bounded
    /// strictly to `< 09:17:00`, failing closed immediately once all legs tick or at `09:17:00`).
    fn has_mixed_day_opening_marks(&self, book: &str, today: &str, hms: &str, cache: &StateCache) -> bool {
        if !self.allow_nrml_overnight_carry || book != "index_fno" {
            return false;
        }
        if hms < "09:15:00" || hms >= "09:17:00" {
            return false;
        }
        let open = cache.open_positions(Some(book));
        if open.len() < 2 {
            return false;
        }
        let mut saw_today = false;
        let mut saw_prior = false;
        for pos in open {
            let (_, ts) = cache.mark_with_timestamp(&pos.instrument_id);
            if ts <= 0 {
                saw_prior = true;
            } else {
                let mark_day = ns_to_ist_date(ts);
                if mark_day == today {
                    saw_today = true;
                } else {
                    saw_prior = true;
                }
            }
        }
        saw_today && saw_prior
    }

    pub fn trigger_kill_switch(&mut self, scope: &str, reason: String) -> Vec<RiskAction> {
        if scope == "GLOBAL" {
            if self.global_halted {
                return vec![];
            }
            self.global_halted = true;
            self.halt_reasons.insert("GLOBAL".into(), reason.clone());
            return vec![
                RiskAction::KillSwitch {
                    scope: "GLOBAL".into(),
                    reason: reason.clone(),
                },
                RiskAction::FlattenAll {
                    book: None,
                    reason: format!("KILL_SWITCH:{reason}"),
                },
            ];
        }
        if self.halted_books.contains(scope) {
            return vec![];
        }
        self.halted_books.insert(scope.to_string());
        self.halt_reasons.insert(scope.to_string(), reason.clone());
        vec![
            RiskAction::KillSwitch {
                scope: scope.to_string(),
                reason: reason.clone(),
            },
            RiskAction::FlattenAll {
                book: Some(scope.to_string()),
                reason: format!("KILL_SWITCH:{reason}"),
            },
        ]
    }

    /// Check 15:12 IST hard flatten & per-book daily loss / trailing drawdown limits.
    pub fn check_session_and_drawdown(
        &mut self,
        clock: &SimClock,
        cache: &StateCache,
    ) -> Vec<RiskAction> {
        let mut actions = Vec::new();
        let hms = clock.hms_ist();
        let today = clock.date_ist();

        if hms >= self.policy.sebi_and_session.hard_flatten_ist
            && self.flatten_triggered_date.as_deref() != Some(today.as_str())
        {
            self.flatten_triggered_date = Some(today.clone());
            if !self.allow_nrml_overnight_carry {
                if !cache.open_positions(None).is_empty() || !cache.active_orders(None).is_empty() {
                    actions.push(RiskAction::FlattenAll {
                        book: None,
                        reason: format!(
                            "NSE_HARD_FLATTEN_{}",
                            self.policy.sebi_and_session.hard_flatten_ist
                        ),
                    });
                }
            } else {
                // Even in NRML overnight-carry mode:
                // - Any `equity_mis` position or active order MUST hard-flatten at 15:12 IST.
                // - Any `index_fno` position that fails `can_carry_position_overnight_nrml` (e.g. 0-DTE expiry,
                //   unhedged short, orphaned wing, non-option) or any active order MUST hard-flatten at 15:12 IST.
                let mut books_to_flatten: BTreeSet<String> = BTreeSet::new();
                for pos in cache.open_positions(None) {
                    if !self.can_carry_position_overnight_nrml(&pos, &today, cache) {
                        books_to_flatten.insert(pos.book);
                    }
                }
                for ord in cache.active_orders(None) {
                    books_to_flatten.insert(ord.book);
                }
                for bname in books_to_flatten {
                    actions.push(RiskAction::FlattenAll {
                        book: Some(bname),
                        reason: format!(
                            "NSE_HARD_FLATTEN_{}",
                            self.policy.sebi_and_session.hard_flatten_ist
                        ),
                    });
                }
            }
        }

        let book_cfgs: Vec<(String, f64, f64)> = self
            .policy
            .books
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    v.daily_loss_limit_pct,
                    v.intraday_trailing_dd_limit_pct,
                )
            })
            .collect();

        for (bname, loss_lim, dd_lim) in book_cfgs {
            if self.global_halted || self.halted_books.contains(&bname) {
                continue;
            }
            if self.has_mixed_day_opening_marks(&bname, &today, &hms, cache) {
                continue;
            }
            let pnl_pct = cache.book_daily_pnl_pct(&bname);
            let dd_pct = cache.book_drawdown_pct(&bname);
            if pnl_pct <= -loss_lim {
                actions.extend(self.trigger_kill_switch(
                    &bname,
                    format!("DAILY_LOSS_LIMIT_BREACHED({pnl_pct:.2}% <= -{loss_lim:.2}%)"),
                ));
            } else if dd_pct >= dd_lim {
                actions.extend(self.trigger_kill_switch(
                    &bname,
                    format!("INTRADAY_DRAWDOWN_LIMIT_BREACHED({dd_pct:.2}% >= {dd_lim:.2}%)"),
                ));
            }
        }
        actions
    }

    pub fn compute_protected_limit(
        &self,
        inst: &Instrument,
        side: Side,
        requested_limit: FixedPrice,
        ref_price: FixedPrice,
    ) -> FixedPrice {
        if requested_limit.is_positive() {
            return inst.round_to_tick(requested_limit, RoundDir::Nearest);
        }
        let seg_key = match inst.segment {
            Segment::EquityMis => "EQUITY_MIS",
            Segment::IndexFuture => "INDEX_FUTURE",
            Segment::IndexOption => "INDEX_OPTION",
        };
        let bps = *self
            .policy
            .sebi_and_session
            .market_protection_bps
            .get(seg_key)
            .unwrap_or(&50);
        let collar_pct = self.policy.sebi_and_session.fat_finger_price_collar_pct.max(0.0);
        let collar_bps = (collar_pct * 100.0).floor() as i64;
        let effective_bps = bps.min(collar_bps);
        let signed_bps = if side == Side::Buy {
            effective_bps
        } else {
            -effective_bps
        };
        let dir = if side == Side::Buy {
            RoundDir::Up
        } else {
            RoundDir::Down
        };
        let raw = ref_price.scale_bps(signed_bps);
        let clamped = if raw.0 < inst.tick_size.0 {
            inst.tick_size
        } else {
            raw
        };
        let candidate = inst.round_to_tick(clamped, dir);
        // Tick-aware collar clamp: on low-priced contracts (e.g. ₹0.10 SELL bid with ₹0.05 tick),
        // rounding outward by one tick can exceed the fat-finger collar (₹0.05 = 50% away).
        // Clamp inward toward ref_price so the limit stays within the collar while still crossing
        // the marketable bid/ask at ref_price.
        let dev_pct = candidate.abs_diff_bps(ref_price) / 100.0;
        if dev_pct > collar_pct {
            let bound = ref_price.scale_bps(if side == Side::Buy {
                collar_bps
            } else {
                -collar_bps
            });
            let bound_clamped = if bound.0 < inst.tick_size.0 {
                inst.tick_size
            } else {
                bound
            };
            let inward_dir = if side == Side::Buy {
                RoundDir::Down
            } else {
                RoundDir::Up
            };
            let safe_tick = inst.round_to_tick(bound_clamped, inward_dir);
            match side {
                Side::Buy => {
                    let min_marketable = inst.round_to_tick(ref_price, RoundDir::Up);
                    if safe_tick >= min_marketable {
                        safe_tick
                    } else {
                        min_marketable
                    }
                }
                Side::Sell => {
                    let max_marketable_raw = inst.round_to_tick(ref_price, RoundDir::Down);
                    let max_marketable = if max_marketable_raw.0 < inst.tick_size.0 {
                        inst.tick_size
                    } else {
                        max_marketable_raw
                    };
                    if safe_tick <= max_marketable {
                        safe_tick
                    } else {
                        max_marketable
                    }
                }
            }
        } else {
            candidate
        }
    }

    fn option_spread_key(inst: &Instrument) -> Option<(String, String, crate::instruments::OptionRight)> {
        if inst.segment != Segment::IndexOption {
            return None;
        }
        Some((
            inst.underlying.clone().unwrap_or_else(|| inst.symbol.clone()),
            inst.expiry.clone().unwrap_or_default(),
            inst.right?,
        ))
    }

    fn position_slot_key(inst: &Instrument) -> String {
        if let Some((und, exp, right)) = Self::option_spread_key(inst) {
            format!("OPT_SPREAD:{und}:{exp}:{right:?}")
        } else {
            inst.canonical_id.clone()
        }
    }

    fn underlying_spot_for_option(inst: &Instrument, cache: &StateCache) -> FixedPrice {
        if let Some(ref und) = inst.underlying {
            let und_upper = und.to_uppercase();
            if let Some(ref exp) = inst.expiry {
                if let Some(snap) = cache.option_chains.get(&(und_upper.clone(), exp.clone())) {
                    if snap.spot_price.is_positive() {
                        return snap.spot_price;
                    }
                }
            }
            // Deterministic fallback: freshest causal snapshot for this underlying (stable expiry tie-break).
            let mut best: Option<(i64, &str, FixedPrice)> = None;
            for ((u, exp), snap) in &cache.option_chains {
                if u == &und_upper && snap.spot_price.is_positive() {
                    let replace = match best {
                        None => true,
                        Some((best_ts, best_exp, _)) => {
                            snap.ts_event_ns > best_ts
                                || (snap.ts_event_ns == best_ts && exp.as_str() < best_exp)
                        }
                    };
                    if replace {
                        best = Some((snap.ts_event_ns, exp.as_str(), snap.spot_price));
                    }
                }
            }
            if let Some((_, _, px)) = best {
                return px;
            }
        }
        inst.strike.unwrap_or(FixedPrice::ZERO)
    }

    /// Count open LONG protective option qty and open+pending SHORT option qty for the same
    /// `(underlying, expiry, right)` across distinct strikes.
    fn option_hedge_coverage(
        inst: &Instrument,
        cache: &StateCache,
    ) -> (i64, i64) {
        let Some(target_key) = Self::option_spread_key(inst) else {
            return (0, 0);
        };
        let mut long_qty = 0i64;
        let mut short_qty = 0i64;
        for pos in cache.open_positions(Some(inst.book_name())) {
            if let Some(pinst) = cache.instruments.get(&pos.instrument_id) {
                if Self::option_spread_key(pinst) == Some(target_key.clone()) {
                    if pos.net_qty > 0 && pinst.strike != inst.strike {
                        long_qty += pos.net_qty;
                    } else if pos.net_qty < 0 {
                        short_qty += pos.net_qty.abs();
                    }
                }
            }
        }
        for ord in cache.active_orders(Some(inst.book_name())) {
            if ord.side == Side::Sell {
                if let Some(pinst) = cache.instruments.get(&ord.instrument_id) {
                    if Self::option_spread_key(pinst) == Some(target_key.clone()) {
                        if ord.reduce_only && pinst.strike != inst.strike {
                            // Wing already reserved for sale cannot hedge a new short.
                            long_qty = (long_qty - ord.remaining_qty()).max(0);
                        } else if !ord.reduce_only {
                            short_qty += ord.remaining_qty();
                        }
                    }
                }
            }
        }
        (long_qty, short_qty)
    }

    /// Returns true if selling `sell_qty` of a currently held LONG option would leave any open
    /// or pending SHORT option on the same `(underlying, expiry, right)` unhedged OR worsen its
    /// worst-case expiration payoff loss (e.g., releasing a tight wing while only a distant wing remains).
    fn would_unhedge_open_short(
        inst: &Instrument,
        sell_qty: i64,
        cache: &StateCache,
    ) -> bool {
        let Some(target_key) = Self::option_spread_key(inst) else {
            return false;
        };
        let mut total_long = 0i64;
        let mut total_short = 0i64;
        let mut legs: Vec<(f64, i64)> = Vec::new();
        for pos in cache.open_positions(Some(inst.book_name())) {
            if let Some(pinst) = cache.instruments.get(&pos.instrument_id) {
                if Self::option_spread_key(pinst) == Some(target_key.clone()) {
                    let strike = pinst.strike.map(|k| k.to_inr()).unwrap_or(0.0);
                    if pos.net_qty > 0 {
                        total_long += pos.net_qty;
                        legs.push((strike, pos.net_qty));
                    } else if pos.net_qty < 0 {
                        total_short += pos.net_qty.abs();
                        legs.push((strike, pos.net_qty));
                    }
                }
            }
        }
        // Count both pending SELL exits on LONG wings AND pending SHORT entries on this spread key.
        let mut pending_long_releases = 0i64;
        for ord in cache.active_orders(Some(inst.book_name())) {
            if ord.side == Side::Sell {
                if let Some(pinst) = cache.instruments.get(&ord.instrument_id) {
                    if Self::option_spread_key(pinst) == Some(target_key.clone()) {
                        let strike = pinst.strike.map(|k| k.to_inr()).unwrap_or(0.0);
                        if ord.reduce_only {
                            pending_long_releases += ord.remaining_qty();
                            legs.push((strike, -ord.remaining_qty()));
                        } else {
                            total_short += ord.remaining_qty();
                            legs.push((strike, -ord.remaining_qty()));
                        }
                    }
                }
            }
        }
        if total_short <= 0 {
            return false;
        }
        if (total_long - pending_long_releases - sell_qty) < total_short {
            return true;
        }
        let before_loss = Self::spread_worst_case_payoff_loss(&legs, target_key.2);
        let mut after_legs = legs;
        after_legs.push((inst.strike.map(|k| k.to_inr()).unwrap_or(0.0), -sell_qty));
        let after_loss = Self::spread_worst_case_payoff_loss(&after_legs, target_key.2);
        after_loss > before_loss + 1e-6
    }

    fn option_delta(inst: &Instrument, spot: f64, now_ns: i64, cache: &StateCache) -> f64 {
        use crate::instruments::OptionRight;
        if let Some(t) = cache.latest_ticks.get(&inst.canonical_id) {
            if let Some(d) = t.delta {
                if d.is_finite() && d.abs() > 1e-9 {
                    return d;
                }
            }
        }
        if let (Some(ref und), Some(ref exp), Some(k), Some(right)) =
            (&inst.underlying, &inst.expiry, inst.strike, inst.right)
        {
            if let Some(snap) = cache.option_chains.get(&(und.to_uppercase(), exp.clone())) {
                for row in &snap.strikes {
                    if (row.strike.to_inr() - k.to_inr()).abs() < 1e-6 {
                        let d = match right {
                            OptionRight::Ce => row.call_delta,
                            OptionRight::Pe => row.put_delta,
                        };
                        if d.is_finite() && d.abs() > 1e-9 {
                            return d;
                        }
                    }
                }
            }
        }
        if spot > 0.0 {
            if let (Some(k), Some(right)) = (inst.strike, inst.right) {
                let k_inr = k.to_inr();
                if k_inr > 0.0 {
                    let tte_sec = inst
                        .expiry
                        .as_deref()
                        .and_then(crate::clock::parse_ymd)
                        .map(|(y, m, d)| {
                            let expiry_close_ns =
                                crate::clock::ist_ymd_hms_to_ns(y, m, d, 15, 30, 0);
                            let rem_sec = (expiry_close_ns - now_ns) as f64 / (NS_PER_SEC as f64);
                            rem_sec.max(60.0)
                        })
                        .unwrap_or(86_400.0);
                    let tte_years = tte_sec / (365.0 * 86_400.0);
                    return black76_greeks(spot, k_inr, tte_years, 0.15, right, 0.065).delta;
                }
            }
        }
        match inst.right {
            Some(OptionRight::Ce) => 0.5,
            Some(OptionRight::Pe) => -0.5,
            None => 0.0,
        }
    }

    fn net_delta_notional(
        book_name: &str,
        underlying: &str,
        now_ns: i64,
        cache: &StateCache,
        candidates: &[(&Instrument, Side, i64, FixedPrice)],
    ) -> f64 {
        let und_upper = underlying.to_uppercase();
        let mut total = 0.0;
        let mut add = |pinst: &Instrument, signed_qty: i64, px_hint: FixedPrice| {
            if signed_qty == 0 {
                return;
            }
            let p_und = pinst
                .underlying
                .as_deref()
                .unwrap_or(&pinst.symbol)
                .to_uppercase();
            if p_und != und_upper {
                return;
            }
            match pinst.segment {
                Segment::IndexFuture => {
                    let mp = cache.mark_price(&pinst.canonical_id);
                    let spot = if mp.is_positive() {
                        mp.to_inr()
                    } else {
                        px_hint.to_inr()
                    };
                    total += (signed_qty as f64) * spot.max(0.0);
                }
                Segment::IndexOption => {
                    let mut spot = Self::underlying_spot_for_option(pinst, cache).to_inr();
                    if spot <= 0.0 {
                        spot = pinst.strike.map(|k| k.to_inr()).unwrap_or(0.0);
                    }
                    let d = Self::option_delta(pinst, spot, now_ns, cache);
                    total += (signed_qty as f64) * d * spot;
                }
                Segment::EquityMis => {}
            }
        };

        for pos in cache.open_positions(Some(book_name)) {
            if let Some(pinst) = cache.instruments.get(&pos.instrument_id) {
                add(pinst, pos.net_qty, pos.avg_entry_price);
            }
        }
        for ord in cache
            .active_orders(Some(book_name))
            .into_iter()
            .filter(|o| !o.reduce_only)
        {
            if let Some(pinst) = cache.instruments.get(&ord.instrument_id) {
                let sq = if ord.side == Side::Buy {
                    ord.remaining_qty()
                } else {
                    -ord.remaining_qty()
                };
                add(pinst, sq, ord.limit_price);
            }
        }
        for &(cinst, cside, cqty, cpx) in candidates {
            let sq = if cside == Side::Buy { cqty } else { -cqty };
            add(cinst, sq, cpx);
        }
        total
    }

    fn option_spread_defined_risk(
        inst: &Instrument,
        cand_qty: i64,
        cand_price: FixedPrice,
        cache: &StateCache,
    ) -> f64 {
        let Some(target_key) = Self::option_spread_key(inst) else {
            return f64::INFINITY;
        };
        let mut legs: Vec<(f64, i64)> = Vec::new();
        let mut short_credit = 0.0;
        let mut long_debit = 0.0;
        for pos in cache.open_positions(Some(inst.book_name())) {
            if let Some(pinst) = cache.instruments.get(&pos.instrument_id) {
                if Self::option_spread_key(pinst) == Some(target_key.clone()) {
                    let strike = pinst.strike.map(|k| k.to_inr()).unwrap_or(0.0);
                    legs.push((strike, pos.net_qty));
                    if pos.net_qty < 0 {
                        let pm = cache.mark_price(&pos.instrument_id);
                        let pmark = if pm.is_positive() {
                            pm
                        } else {
                            pos.avg_entry_price
                        };
                        short_credit += (pos.net_qty.abs() as f64) * pmark.to_inr().max(0.0);
                    } else if pos.net_qty > 0 {
                        let wing_px = if pos.avg_entry_price.is_positive() {
                            pos.avg_entry_price
                        } else {
                            cache.mark_price(&pos.instrument_id)
                        };
                        long_debit += (pos.net_qty as f64) * wing_px.to_inr().max(0.0);
                    }
                }
            }
        }
        for ord in cache.active_orders(Some(inst.book_name())) {
            if ord.side != Side::Sell {
                continue;
            }
            if let Some(pinst) = cache.instruments.get(&ord.instrument_id) {
                if Self::option_spread_key(pinst) == Some(target_key.clone()) {
                    let strike = pinst.strike.map(|k| k.to_inr()).unwrap_or(0.0);
                    legs.push((strike, -ord.remaining_qty()));
                    if !ord.reduce_only {
                        let px = if ord.limit_price.is_positive() {
                            ord.limit_price
                        } else {
                            cache.mark_price(&ord.instrument_id)
                        };
                        short_credit += (ord.remaining_qty() as f64) * px.to_inr().max(0.0);
                    }
                }
            }
        }
        legs.push((inst.strike.map(|k| k.to_inr()).unwrap_or(0.0), -cand_qty));
        short_credit += (cand_qty as f64) * cand_price.to_inr().max(0.0);
        (Self::spread_worst_case_payoff_loss(&legs, target_key.2) + long_debit - short_credit)
            .max(0.0)
    }

    /// Exact worst-case expiration intrinsic payoff loss across a set of same-side option legs
    /// `(strike, signed_qty)` where `signed_qty > 0` for long and `< 0` for short.
    fn spread_worst_case_payoff_loss(
        legs: &[(f64, i64)],
        right: crate::instruments::OptionRight,
    ) -> f64 {
        use crate::instruments::OptionRight;
        if legs.is_empty() {
            return 0.0;
        }
        let net_signed: i64 = legs.iter().map(|(_, sq)| *sq).sum();
        if right == OptionRight::Ce && net_signed < 0 {
            return f64::INFINITY;
        }
        let mut test_spots = vec![0.0_f64];
        for (k, _) in legs {
            if *k > 0.0 {
                test_spots.push(*k);
            }
        }
        let mut min_payoff = 0.0_f64;
        for s in test_spots {
            let mut payoff = 0.0_f64;
            for (k, sq) in legs {
                let intrinsic = match right {
                    OptionRight::Ce => (s - *k).max(0.0),
                    OptionRight::Pe => (*k - s).max(0.0),
                };
                payoff += (*sq as f64) * intrinsic;
            }
            if payoff < min_payoff {
                min_payoff = payoff;
            }
        }
        (-min_payoff).max(0.0)
    }

    /// Conservative SEBI/NSE portfolio margin estimator with:
    /// - Deterministic BTreeMap aggregation across process restarts
    /// - Exact strike-width worst-case payoff loss floor using ONLY filled long protection
    ///   (unfilled option BUY orders reserve buyer premium only; pending wing sales are deducted)
    /// - Opposite-side SPAN offset for paired CE+PE Iron Condors ONLY when short strikes
    ///   do not overlap (`max_short_pe <= min_short_ce`).
    fn estimate_book_margin(
        &self,
        book_name: &str,
        book_cfg: &BookPolicy,
        today: &str,
        cache: &StateCache,
        candidate: Option<(&Instrument, Side, i64, FixedPrice, bool)>,
    ) -> f64 {
        use crate::instruments::OptionRight;
        #[derive(Default)]
        struct ExpiryGroup {
            ce_short_qty: i64,
            ce_short_span: f64,
            ce_short_credit: f64,
            ce_min_short_strike: Option<f64>,
            ce_legs: Vec<(f64, i64)>,
            pe_short_qty: i64,
            pe_short_span: f64,
            pe_short_credit: f64,
            pe_max_short_strike: Option<f64>,
            pe_legs: Vec<(f64, i64)>,
        }

        let mut non_opt_margin = 0.0;
        let mut opt_buyer_premium = 0.0;
        let mut opt_groups: BTreeMap<(String, String), ExpiryGroup> = BTreeMap::new();

        let mut add_leg = |pinst: &Instrument,
                           side: Side,
                           qty: i64,
                           price: FixedPrice,
                           has_hedge: bool,
                           counts_as_filled_protection: bool| {
            if qty <= 0 {
                return;
            }
            // For NRML overnight-carry sessions (`1-DTE -> 0-DTE`), conservatively price option
            // margin using expiry-day ELM (`is_exp = true`) on entry day too, guaranteeing the
            // carried condor fits inside next-morning `0-DTE` broker margin without a shortfall.
            let is_exp = pinst.expiry.as_deref() == Some(today)
                || (self.allow_nrml_overnight_carry && pinst.segment == Segment::IndexOption);
            match pinst.segment {
                Segment::IndexOption => {
                    let key = (
                        pinst.underlying.clone().unwrap_or_else(|| pinst.symbol.clone()),
                        pinst.expiry.clone().unwrap_or_default(),
                    );
                    let strike = pinst.strike.map(|k| k.to_inr()).unwrap_or(0.0);
                    if side == Side::Buy {
                        opt_buyer_premium += estimate_required_margin(
                            pinst,
                            Side::Buy,
                            qty,
                            price,
                            FixedPrice::ZERO,
                            book_cfg.max_leverage,
                            is_exp,
                            false,
                        );
                        if counts_as_filled_protection {
                            let grp = opt_groups.entry(key).or_default();
                            match pinst.right {
                                Some(OptionRight::Ce) => grp.ce_legs.push((strike, qty)),
                                Some(OptionRight::Pe) => grp.pe_legs.push((strike, qty)),
                                None => {}
                            }
                        }
                    } else {
                        let spot = Self::underlying_spot_for_option(pinst, cache);
                        let m = estimate_required_margin(
                            pinst,
                            Side::Sell,
                            qty,
                            price,
                            spot,
                            book_cfg.max_leverage,
                            is_exp,
                            has_hedge,
                        );
                        let credit = (qty as f64) * price.to_inr().max(0.0);
                        let grp = opt_groups.entry(key).or_default();
                        match pinst.right {
                            Some(OptionRight::Ce) => {
                                grp.ce_short_qty += qty;
                                grp.ce_short_span += m;
                                grp.ce_short_credit += credit;
                                grp.ce_min_short_strike = Some(
                                    grp.ce_min_short_strike.map_or(strike, |prev| prev.min(strike)),
                                );
                                grp.ce_legs.push((strike, -qty));
                            }
                            Some(OptionRight::Pe) => {
                                grp.pe_short_qty += qty;
                                grp.pe_short_span += m;
                                grp.pe_short_credit += credit;
                                grp.pe_max_short_strike = Some(
                                    grp.pe_max_short_strike.map_or(strike, |prev| prev.max(strike)),
                                );
                                grp.pe_legs.push((strike, -qty));
                            }
                            None => non_opt_margin += m,
                        }
                    }
                }
                _ => {
                    non_opt_margin += estimate_required_margin(
                        pinst,
                        side,
                        qty,
                        price,
                        price,
                        book_cfg.max_leverage,
                        is_exp,
                        has_hedge,
                    );
                }
            }
        };

        for pos in cache.open_positions(Some(book_name)) {
            if let Some(pinst) = cache.instruments.get(&pos.instrument_id) {
                let pm = cache.mark_price(&pos.instrument_id);
                let pmark = if pm.is_positive() {
                    pm
                } else {
                    pos.avg_entry_price
                };
                let pside = if pos.net_qty > 0 {
                    Side::Buy
                } else {
                    Side::Sell
                };
                add_leg(pinst, pside, pos.net_qty.abs(), pmark, true, true);
            }
        }
        for order in cache
            .active_orders(Some(book_name))
            .into_iter()
            .filter(|o| !o.reduce_only)
        {
            if let Some(pinst) = cache.instruments.get(&order.instrument_id) {
                let px = if order.limit_price.is_positive() {
                    order.limit_price
                } else {
                    cache.mark_price(&order.instrument_id)
                };
                add_leg(pinst, order.side, order.remaining_qty(), px, true, false);
            }
        }
        if let Some((cinst, cside, cqty, cpx, chedge)) = candidate {
            add_leg(cinst, cside, cqty, cpx, chedge, false);
        }
        drop(add_leg);

        // Deduct pending reduce-only option wing sales from filled protection.
        for order in cache
            .active_orders(Some(book_name))
            .into_iter()
            .filter(|o| o.reduce_only && o.side == Side::Sell)
        {
            if let Some(pinst) = cache.instruments.get(&order.instrument_id) {
                if pinst.segment == Segment::IndexOption {
                    let key = (
                        pinst.underlying.clone().unwrap_or_else(|| pinst.symbol.clone()),
                        pinst.expiry.clone().unwrap_or_default(),
                    );
                    let strike = pinst.strike.map(|k| k.to_inr()).unwrap_or(0.0);
                    let grp = opt_groups.entry(key).or_default();
                    match pinst.right {
                        Some(OptionRight::Ce) => grp.ce_legs.push((strike, -order.remaining_qty())),
                        Some(OptionRight::Pe) => grp.pe_legs.push((strike, -order.remaining_qty())),
                        None => {}
                    }
                }
            }
        }

        let mut opt_short_margin = 0.0;
        for grp in opt_groups.values() {
            let ce_payoff_loss =
                (Self::spread_worst_case_payoff_loss(&grp.ce_legs, OptionRight::Ce)
                    - grp.ce_short_credit)
                    .max(0.0);
            let pe_payoff_loss =
                (Self::spread_worst_case_payoff_loss(&grp.pe_legs, OptionRight::Pe)
                    - grp.pe_short_credit)
                    .max(0.0);
            let ce_req = grp.ce_short_span.max(ce_payoff_loss);
            let pe_req = grp.pe_short_span.max(pe_payoff_loss);

            let non_overlapping = match (grp.pe_max_short_strike, grp.ce_min_short_strike) {
                (Some(pe_k), Some(ce_k)) => pe_k <= ce_k,
                _ => false,
            };
            if grp.ce_short_qty > 0 && grp.pe_short_qty > 0 && non_overlapping {
                // Opposite-side SPAN offset ONLY when short strikes do not overlap:
                // NIFTY cannot expire both above short CE and below short PE.
                let paired = grp.ce_short_qty.min(grp.pe_short_qty) as f64;
                let ce_unit = ce_req / (grp.ce_short_qty as f64);
                let pe_unit = pe_req / (grp.pe_short_qty as f64);
                let paired_m = paired * ce_unit.max(pe_unit);
                let excess_m = ((grp.ce_short_qty - grp.pe_short_qty).max(0) as f64) * ce_unit
                    + ((grp.pe_short_qty - grp.ce_short_qty).max(0) as f64) * pe_unit;
                opt_short_margin += paired_m + excess_m;
            } else {
                opt_short_margin += ce_req + pe_req;
            }
        }
        non_opt_margin + opt_buyer_premium + opt_short_margin
    }

    fn is_risk_reducing(
        &self,
        inst: &Instrument,
        intent: &OrderIntentCommand,
        cache: &StateCache,
    ) -> bool {
        let pos = cache.position(inst.book_name(), &inst.canonical_id);
        if pos.net_qty == 0 {
            return false;
        }
        let opposes = (pos.net_qty > 0 && intent.side == Side::Sell)
            || (pos.net_qty < 0 && intent.side == Side::Buy);
        if !opposes {
            return false;
        }
        let already_closing: i64 = cache
            .active_orders(Some(inst.book_name()))
            .iter()
            .filter(|o| o.instrument_id == inst.canonical_id && o.side == intent.side)
            .map(|o| o.remaining_qty())
            .sum();
        let remaining_closable = (pos.net_qty.abs() - already_closing).max(0);
        intent.qty <= remaining_closable
    }

    pub fn evaluate(
        &mut self,
        intent: &OrderIntentCommand,
        clock: &SimClock,
        cache: &StateCache,
    ) -> RiskVerdict {
        self.evaluate_with_paired_siblings(intent, &[], clock, cache)
    }

    /// Evaluate `intent`, optionally alongside `paired_siblings` being submitted atomically
    /// in the same opposite-right (`CE` + `PE`) same-side option entry batch so delta-neutral
    /// paired spreads/condors are checked against `max_net_delta_notional_inr` jointly while
    /// preserving all single-order risk, margin, velocity, collar, and hedge invariants.
    pub fn evaluate_with_paired_siblings(
        &mut self,
        intent: &OrderIntentCommand,
        paired_siblings: &[&OrderIntentCommand],
        clock: &SimClock,
        cache: &StateCache,
    ) -> RiskVerdict {
        let now = clock.now_ns();
        let Some(inst) = cache.instruments.get(&intent.instrument_id) else {
            return RiskVerdict {
                approved: false,
                reason: format!("UNKNOWN_INSTRUMENT:{}", intent.instrument_id),
                approved_limit_price: FixedPrice::ZERO,
            };
        };

        if let Err(e) = inst.validate_quantity(intent.qty) {
            return RiskVerdict {
                approved: false,
                reason: format!("INVALID_QUANTITY:{e}"),
                approved_limit_price: FixedPrice::ZERO,
            };
        }

        let sebi = &self.policy.sebi_and_session;
        let sec_cutoff = now - NS_PER_SEC;
        let min_cutoff = now - 60 * NS_PER_SEC;
        while self
            .order_ts_sec
            .front()
            .map(|&t| t <= sec_cutoff)
            .unwrap_or(false)
        {
            self.order_ts_sec.pop_front();
        }
        while self
            .order_ts_min
            .front()
            .map(|&t| t <= min_cutoff)
            .unwrap_or(false)
        {
            self.order_ts_min.pop_front();
        }

        let max_ops = sebi.max_orders_per_second.min(8);
        if self.order_ts_sec.len() >= max_ops {
            return RiskVerdict {
                approved: false,
                reason: format!(
                    "SEBI_OPS_THROTTLE_EXCEEDED({}>={}/s)",
                    self.order_ts_sec.len(),
                    max_ops
                ),
                approved_limit_price: FixedPrice::ZERO,
            };
        }
        if !intent.is_emergency_flatten && self.order_ts_min.len() >= sebi.max_orders_per_minute {
            return RiskVerdict {
                approved: false,
                reason: format!(
                    "RUNAWAY_OPM_THROTTLE_EXCEEDED({}>={}/m)",
                    self.order_ts_min.len(),
                    sebi.max_orders_per_minute
                ),
                approved_limit_price: FixedPrice::ZERO,
            };
        }

        // Select among fresh, causal reference samples before collar & staleness checks.
        let stale_ns = (sebi.stale_feed_timeout_sec * NS_PER_SEC as f64) as i64;
        let is_fresh = |ts: i64| ts > 0 && ts <= now && now - ts <= stale_ns;

        let quote_sample = match cache.latest_ticks.get(&inst.canonical_id) {
            Some(t) if t.bid.is_positive() && t.ask.is_positive() && t.bid < t.ask => {
                let quote_px = match intent.side {
                    Side::Buy => t.ask,
                    Side::Sell => t.bid,
                };
                Some((quote_px, t.ts_event_ns))
            }
            _ => None,
        };
        let (m_px, m_ts) = cache.mark_with_timestamp(&inst.canonical_id);
        let mark_sample = if m_px.is_positive() {
            Some((m_px, m_ts))
        } else {
            None
        };

        let (mut ref_price, ref_ts_ns) = match (quote_sample, mark_sample) {
            (Some((qp, qt)), _) if is_fresh(qt) => (qp, qt),
            (_, Some((mp, mt))) if inst.segment != Segment::IndexOption && is_fresh(mt) => {
                (mp, mt)
            }
            (Some((qp, qt)), Some((_, mt))) if qt >= mt => (qp, qt),
            (_, Some((mp, mt))) => (mp, mt),
            (Some((qp, qt)), None) => (qp, qt),
            (None, None) => (FixedPrice::ZERO, 0),
        };
        if !ref_price.is_positive() {
            if intent.is_emergency_flatten && intent.limit_price.is_positive() {
                ref_price = intent.limit_price;
            } else {
                return RiskVerdict {
                    approved: false,
                    reason: format!("NO_MARKET_PRICE:{}", inst.canonical_id),
                    approved_limit_price: FixedPrice::ZERO,
                };
            }
        }

        let protected_limit =
            self.compute_protected_limit(inst, intent.side, intent.limit_price, ref_price);
        if intent.order_type == OrderType::SlLimit {
            let Some(tp) = intent.trigger_price.filter(|p| p.is_positive()) else {
                return RiskVerdict {
                    approved: false,
                    reason: "INVALID_STOP_LIMIT_TRIGGER".into(),
                    approved_limit_price: FixedPrice::ZERO,
                };
            };
            if intent.side == Side::Buy && protected_limit < tp {
                return RiskVerdict {
                    approved: false,
                    reason: "INVALID_STOP_LIMIT_PRICES:BUY_LIMIT_BELOW_TRIGGER".into(),
                    approved_limit_price: FixedPrice::ZERO,
                };
            }
            if intent.side == Side::Sell && protected_limit > tp {
                return RiskVerdict {
                    approved: false,
                    reason: "INVALID_STOP_LIMIT_PRICES:SELL_LIMIT_ABOVE_TRIGGER".into(),
                    approved_limit_price: FixedPrice::ZERO,
                };
            }
        }
        let dev_pct = protected_limit.abs_diff_bps(ref_price) / 100.0;
        if !intent.is_emergency_flatten && dev_pct > sebi.fat_finger_price_collar_pct {
            return RiskVerdict {
                approved: false,
                reason: format!(
                    "FAT_FINGER_COLLAR_BREACHED(dev={dev_pct:.2}% > {}%)",
                    sebi.fat_finger_price_collar_pct
                ),
                approved_limit_price: FixedPrice::ZERO,
            };
        }

        let explicit_reduce = intent.reduce_only || intent.is_emergency_flatten;
        if explicit_reduce && !self.is_risk_reducing(inst, intent, cache) {
            return RiskVerdict {
                approved: false,
                reason: "REDUCE_ONLY_WOULD_INCREASE_OR_REVERSE_POSITION".into(),
                approved_limit_price: FixedPrice::ZERO,
            };
        }
        if explicit_reduce {
            let bname = inst.book_name();
            if inst.segment == Segment::IndexOption
                && intent.side == Side::Sell
                && self
                    .policy
                    .books
                    .get(bname)
                    .map(|b| b.require_defined_risk_hedges_for_shorts)
                    .unwrap_or(true)
                && Self::would_unhedge_open_short(inst, intent.qty, cache)
            {
                return RiskVerdict {
                    approved: false,
                    reason: "CANNOT_RELEASE_PROTECTIVE_HEDGE_BEFORE_SHORT_COVERED".into(),
                    approved_limit_price: FixedPrice::ZERO,
                };
            }
            self.order_ts_sec.push_back(now);
            self.order_ts_min.push_back(now);
            return RiskVerdict {
                approved: true,
                reason: "APPROVED_RISK_REDUCING".into(),
                approved_limit_price: protected_limit,
            };
        }

        if !is_fresh(ref_ts_ns) {
            return RiskVerdict {
                approved: false,
                reason: "STALE_OR_FUTURE_INSTRUMENT_PRICE".into(),
                approved_limit_price: FixedPrice::ZERO,
            };
        }

        let bname = inst.book_name();
        if self.global_halted {
            return RiskVerdict {
                approved: false,
                reason: "GLOBAL_KILL_SWITCH_ACTIVE".into(),
                approved_limit_price: FixedPrice::ZERO,
            };
        }
        if self.halted_books.contains(bname) {
            return RiskVerdict {
                approved: false,
                reason: format!("BOOK_HALTED:{bname}"),
                approved_limit_price: FixedPrice::ZERO,
            };
        }

        let hms = clock.hms_ist();
        if hms < sebi.entry_start_ist {
            return RiskVerdict {
                approved: false,
                reason: format!("BEFORE_ENTRY_WINDOW({hms} < {})", sebi.entry_start_ist),
                approved_limit_price: FixedPrice::ZERO,
            };
        }
        if hms >= sebi.no_new_entries_ist {
            return RiskVerdict {
                approved: false,
                reason: format!(
                    "AFTER_NO_NEW_ENTRIES_CUTOFF({hms} >= {})",
                    sebi.no_new_entries_ist
                ),
                approved_limit_price: FixedPrice::ZERO,
            };
        }

        if inst.is_asm_esm {
            return RiskVerdict {
                approved: false,
                reason: format!("SURVEILLANCE_EXCLUDED_ASM_ESM:{}", inst.canonical_id),
                approved_limit_price: FixedPrice::ZERO,
            };
        }

        let Some(book_cfg) = self.policy.books.get(bname) else {
            return RiskVerdict {
                approved: false,
                reason: format!("MISSING_POLICY_BOOK:{bname}"),
                approved_limit_price: FixedPrice::ZERO,
            };
        };
        if inst.segment == Segment::IndexOption
            && intent.side == Side::Sell
            && book_cfg.require_defined_risk_hedges_for_shorts
        {
            if !intent.has_protective_hedge {
                return RiskVerdict {
                    approved: false,
                    reason: "NAKED_OPTION_SHORT_FORBIDDEN_BY_POLICY".into(),
                    approved_limit_price: FixedPrice::ZERO,
                };
            }
            let (held_long_qty, existing_short_qty) = Self::option_hedge_coverage(inst, cache);
            if held_long_qty < existing_short_qty + intent.qty {
                return RiskVerdict {
                    approved: false,
                    reason: format!(
                        "UNFILLED_OR_INSUFFICIENT_PROTECTIVE_HEDGE(long={held_long_qty}<short={} + req={})",
                        existing_short_qty, intent.qty
                    ),
                    approved_limit_price: FixedPrice::ZERO,
                };
            }
        }

        let open_pos = cache.open_positions(Some(bname));
        let pending: Vec<_> = cache
            .active_orders(Some(bname))
            .into_iter()
            .filter(|o| !o.reduce_only)
            .collect();
        let occupied: BTreeSet<String> = open_pos
            .iter()
            .filter_map(|p| cache.instruments.get(&p.instrument_id).map(Self::position_slot_key))
            .chain(
                pending
                    .iter()
                    .filter_map(|o| cache.instruments.get(&o.instrument_id).map(Self::position_slot_key)),
            )
            .collect();
        let cand_slot = Self::position_slot_key(inst);
        if !occupied.contains(&cand_slot) && occupied.len() >= book_cfg.max_open_positions {
            return RiskVerdict {
                approved: false,
                reason: format!(
                    "MAX_OPEN_POSITIONS_REACHED({}>={})",
                    occupied.len(),
                    book_cfg.max_open_positions
                ),
                approved_limit_price: FixedPrice::ZERO,
            };
        }

        let equity = cache.book_equity(bname);
        if equity <= 0.0 {
            return RiskVerdict {
                approved: false,
                reason: format!("ZERO_OR_NEGATIVE_BOOK_EQUITY:{bname}"),
                approved_limit_price: FixedPrice::ZERO,
            };
        }
        let today = clock.date_ist();

        let total_margin = self.estimate_book_margin(
            bname,
            book_cfg,
            &today,
            cache,
            Some((inst, intent.side, intent.qty, protected_limit, intent.has_protective_hedge)),
        );
        if total_margin > equity {
            return RiskVerdict {
                approved: false,
                reason: format!(
                    "INSUFFICIENT_MARGIN(projected={total_margin:.2}>eq={equity:.2})"
                ),
                approved_limit_price: FixedPrice::ZERO,
            };
        }

        // Single-position notional cap (e.g. equity_mis max_single_position_notional_pct = 100%)
        let open_inst_qty = cache.position(bname, &inst.canonical_id).net_qty;
        let pending_inst_signed: i64 = pending
            .iter()
            .filter(|o| o.instrument_id == inst.canonical_id)
            .map(|o| {
                if o.side == Side::Buy {
                    o.remaining_qty()
                } else {
                    -o.remaining_qty()
                }
            })
            .sum();
        let cand_signed = if intent.side == Side::Buy {
            intent.qty
        } else {
            -intent.qty
        };
        let projected_inst_qty = open_inst_qty + pending_inst_signed + cand_signed;
        if let Some(max_notional_pct) = book_cfg.max_single_position_notional_pct {
            if max_notional_pct > 0.0 {
                let projected_notional = (projected_inst_qty.abs() as f64) * ref_price.to_inr();
                let limit_notional = equity * (max_notional_pct / 100.0);
                if projected_notional > limit_notional + 1e-6 {
                    return RiskVerdict {
                        approved: false,
                        reason: format!(
                            "MAX_SINGLE_POSITION_NOTIONAL_EXCEEDED(projected={projected_notional:.2}>limit={limit_notional:.2})"
                        ),
                        approved_limit_price: FixedPrice::ZERO,
                    };
                }
            }
        }

        // Index net delta-notional cap (e.g. index_fno max_net_delta_notional_inr = 300000)
        if let Some(max_delta_notional) = book_cfg.max_net_delta_notional_inr {
            if max_delta_notional > 0.0
                && matches!(inst.segment, Segment::IndexOption | Segment::IndexFuture)
            {
                let und_name = inst.underlying.as_deref().unwrap_or(&inst.symbol);
                let cur_dn = Self::net_delta_notional(bname, und_name, now, cache, &[]);
                let mut delta_candidates: Vec<(&Instrument, Side, i64, FixedPrice)> =
                    vec![(inst, intent.side, intent.qty, protected_limit)];
                if !paired_siblings.is_empty() && inst.segment == Segment::IndexOption {
                    let has_opposite_right = paired_siblings.iter().any(|sib| {
                        !sib.reduce_only
                            && !sib.is_emergency_flatten
                            && sib.side == intent.side
                            && sib.qty > 0
                            && cache.instruments.get(&sib.instrument_id).is_some_and(|si| {
                                si.segment == Segment::IndexOption
                                    && si.book_name() == bname
                                    && si
                                        .underlying
                                        .as_deref()
                                        .unwrap_or(&si.symbol)
                                        .eq_ignore_ascii_case(und_name)
                                    && si.right.is_some()
                                    && inst.right.is_some()
                                    && si.right != inst.right
                            })
                    });
                    if has_opposite_right {
                        for sib in paired_siblings {
                            if sib.reduce_only
                                || sib.is_emergency_flatten
                                || sib.side != intent.side
                                || sib.qty <= 0
                            {
                                continue;
                            }
                            if let Some(si) = cache.instruments.get(&sib.instrument_id) {
                                if si.segment == Segment::IndexOption
                                    && si.book_name() == bname
                                    && si
                                        .underlying
                                        .as_deref()
                                        .unwrap_or(&si.symbol)
                                        .eq_ignore_ascii_case(und_name)
                                {
                                    let spx = if sib.limit_price.is_positive() {
                                        sib.limit_price
                                    } else {
                                        cache.mark_price(&si.canonical_id)
                                    };
                                    delta_candidates.push((si, sib.side, sib.qty, spx));
                                }
                            }
                        }
                    }
                }
                let proj_dn =
                    Self::net_delta_notional(bname, und_name, now, cache, &delta_candidates);
                if proj_dn.abs() > max_delta_notional + 1e-6 && proj_dn.abs() >= cur_dn.abs() - 1e-6
                {
                    return RiskVerdict {
                        approved: false,
                        reason: format!(
                            "MAX_NET_DELTA_NOTIONAL_EXCEEDED(projected={:.2}>limit={max_delta_notional:.2})",
                            proj_dn.abs()
                        ),
                        approved_limit_price: FixedPrice::ZERO,
                    };
                }
            }
        }

        // Per-trade risk limit (explicit stop_loss_price or verifiable defined/collar risk)
        if book_cfg.max_risk_per_trade_pct > 0.0 {
            let max_risk_inr = equity * (book_cfg.max_risk_per_trade_pct / 100.0);
            let same_dir_open = if intent.side == Side::Buy {
                open_inst_qty.max(0)
            } else {
                (-open_inst_qty).max(0)
            };
            let same_dir_pending: i64 = pending
                .iter()
                .filter(|o| o.instrument_id == inst.canonical_id && o.side == intent.side)
                .map(|o| o.remaining_qty())
                .sum();
            let projected_same_dir_qty = same_dir_open + same_dir_pending + intent.qty;
            let entry_ref = if intent.limit_price.is_positive() {
                protected_limit
            } else {
                ref_price
            };
            let est_risk = if let Some(sl) = intent.stop_loss_price {
                if !sl.is_positive() {
                    return RiskVerdict {
                        approved: false,
                        reason: "INVALID_STOP_LOSS_PRICE".into(),
                        approved_limit_price: FixedPrice::ZERO,
                    };
                }
                if (intent.side == Side::Buy && sl >= entry_ref)
                    || (intent.side == Side::Sell && sl <= entry_ref)
                {
                    return RiskVerdict {
                        approved: false,
                        reason: "INVALID_STOP_LOSS_PRICE:NON_PROTECTIVE_DIRECTION".into(),
                        approved_limit_price: FixedPrice::ZERO,
                    };
                }
                (entry_ref.to_inr() - sl.to_inr()).abs() * (projected_same_dir_qty as f64)
            } else {
                match inst.segment {
                    Segment::EquityMis | Segment::IndexFuture => {
                        (projected_inst_qty.abs() as f64)
                            * ref_price.to_inr()
                            * (sebi.fat_finger_price_collar_pct / 100.0)
                    }
                    Segment::IndexOption => {
                        if intent.side == Side::Buy {
                            (projected_same_dir_qty as f64) * entry_ref.to_inr()
                        } else {
                            Self::option_spread_defined_risk(inst, intent.qty, entry_ref, cache)
                        }
                    }
                }
            };
            if est_risk > max_risk_inr + 1e-6 {
                return RiskVerdict {
                    approved: false,
                    reason: format!(
                        "MAX_RISK_PER_TRADE_EXCEEDED(est_risk={est_risk:.2}>limit={max_risk_inr:.2})"
                    ),
                    approved_limit_price: FixedPrice::ZERO,
                };
            }
        }

        self.order_ts_sec.push_back(now);
        self.order_ts_min.push_back(now);
        RiskVerdict {
            approved: true,
            reason: "APPROVED".into(),
            approved_limit_price: protected_limit,
        }
    }
}

pub struct PositionReconciler {
    pub max_consecutive_mismatches: usize,
    pub consecutive_mismatches: usize,
}

impl PositionReconciler {
    pub fn new(max_consecutive_mismatches: usize) -> Self {
        Self {
            max_consecutive_mismatches,
            consecutive_mismatches: 0,
        }
    }

    pub fn reconcile(
        &mut self,
        cache: &StateCache,
        broker_positions: &BTreeMap<String, i64>,
    ) -> Result<(), (usize, BTreeMap<String, (i64, i64)>)> {
        let mut local: BTreeMap<String, i64> = BTreeMap::new();
        for pos in cache.open_positions(None) {
            *local.entry(pos.instrument_id).or_insert(0) += pos.net_qty;
        }
        let mut diffs = BTreeMap::new();
        let all_keys: BTreeSet<String> = local
            .keys()
            .chain(broker_positions.keys())
            .cloned()
            .collect();
        for k in all_keys {
            let lq = *local.get(&k).unwrap_or(&0);
            let bq = *broker_positions.get(&k).unwrap_or(&0);
            if lq != bq {
                diffs.insert(k, (lq, bq));
            }
        }
        if diffs.is_empty() {
            self.consecutive_mismatches = 0;
            Ok(())
        } else {
            self.consecutive_mismatches += 1;
            Err((self.consecutive_mismatches, diffs))
        }
    }
}

#[cfg(test)]
mod slice_b_risk_tests {
    use super::*;
    use crate::clock::ist_ymd_hms_to_ns;
    use crate::events::{KernelEvent, OptionChainSnapshotEvent, TickEvent};
    use crate::instruments::{Exchange, InstrumentRegistry, OptionRight};
    use crate::kernel::TradingKernel;

    fn policy() -> Policy {
        Policy::from_json_str(include_str!("../../../../config/policy.json")).unwrap()
    }

    #[test]
    fn cheap_option_marketable_limit_collar_is_tick_aware_and_crosses_bid() {
        let mut reg = InstrumentRegistry::new();
        let opt = Instrument::index_option("NIFTY", "2026-11-26", 26500.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        reg.register(opt.clone());
        let t0 = ist_ymd_hms_to_ns(2026, 11, 26, 14, 0, 0);
        let mut k = TradingKernel::new(policy(), t0, reg, false, 42);
        k.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t0,
            instrument_id: opt.canonical_id.clone(),
            ltp: FixedPrice::from_inr(0.10),
            bid: FixedPrice::from_inr(0.10),
            ask: FixedPrice::from_inr(0.15),
            bid_qty: 650,
            ask_qty: 650,
            volume: 10_000,
            oi: 50_000,
            iv: Some(15.0),
            delta: Some(0.01),
        }));
        // Open +65 long at ₹0.15 ask (marketable BUY must compute ₹0.15, not ₹0.20 rejected at 33%!)
        let buy_cmd = OrderIntentCommand {
            ts_ns: t0,
            strategy_id: "s".into(),
            instrument_id: opt.canonical_id.clone(),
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
            tag: "CHEAP_BUY".into(),
        };
        let v_buy = k.risk.evaluate(&buy_cmd, &k.clock, &k.cache);
        assert!(v_buy.approved, "cheap option BUY should approve: {}", v_buy.reason);
        assert_eq!(v_buy.approved_limit_price, FixedPrice::from_inr(0.15));

        k.feed_event(KernelEvent::OrderIntent(buy_cmd));
        k.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t0 + NS_PER_SEC,
            instrument_id: opt.canonical_id.clone(),
            ltp: FixedPrice::from_inr(0.10),
            bid: FixedPrice::from_inr(0.10),
            ask: FixedPrice::from_inr(0.15),
            bid_qty: 650,
            ask_qty: 650,
            volume: 10_000,
            oi: 50_000,
            iv: Some(15.0),
            delta: Some(0.01),
        }));
        assert_eq!(k.cache.position("index_fno", &opt.canonical_id).net_qty, 65);

        // Reduce-only SELL on ₹0.10 bid must compute ₹0.10 (NOT ₹0.05 rejected as 50% fat-finger!)
        let sell_cmd = OrderIntentCommand {
            ts_ns: t0 + NS_PER_SEC,
            strategy_id: "s".into(),
            instrument_id: opt.canonical_id.clone(),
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
            tag: "CHEAP_SELL".into(),
        };
        let v_sell = k.risk.evaluate(&sell_cmd, &k.clock, &k.cache);
        assert!(v_sell.approved, "cheap option SELL should approve: {}", v_sell.reason);
        assert_eq!(v_sell.approved_limit_price, FixedPrice::from_inr(0.10));
    }

    #[test]
    fn fallback_spread_defined_risk_includes_wing_premium_paid() {
        let expiry = "2026-11-26";
        let mut reg = InstrumentRegistry::new();
        let long_ce = Instrument::index_option("NIFTY", expiry, 25700.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        let short_ce = Instrument::index_option("NIFTY", expiry, 25600.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        reg.register(long_ce.clone());
        reg.register(short_ce.clone());
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);
        let mut k = TradingKernel::new(policy(), t0, reg, false, 42);
        // Buy 25700 CE wing @ ₹10 (avg entry ~10.00)
        k.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t0,
            instrument_id: long_ce.canonical_id.clone(),
            ltp: FixedPrice::from_inr(10.0),
            bid: FixedPrice::from_inr(9.95),
            ask: FixedPrice::from_inr(10.0),
            bid_qty: 650,
            ask_qty: 650,
            volume: 100_000,
            oi: 500_000,
            iv: Some(15.0),
            delta: Some(0.05),
        }));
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
            tag: "WING".into(),
        }));
        k.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t0 + NS_PER_SEC,
            instrument_id: long_ce.canonical_id.clone(),
            ltp: FixedPrice::from_inr(10.0),
            bid: FixedPrice::from_inr(9.95),
            ask: FixedPrice::from_inr(10.0),
            bid_qty: 650,
            ask_qty: 650,
            volume: 100_000,
            oi: 500_000,
            iv: Some(15.0),
            delta: Some(0.05),
        }));
        assert_eq!(k.cache.position("index_fno", &long_ce.canonical_id).net_qty, 65);
        let wing_avg = k.cache.position("index_fno", &long_ce.canonical_id).avg_entry_price.to_inr();
        // Credit spread: 100-pt width, sell 25600 CE @ ₹25, paid wing_avg (~₹10) -> max loss = (100 - 25 + wing_avg) * 65
        let est = RiskEngine::option_spread_defined_risk(
            &short_ce,
            65,
            FixedPrice::from_inr(25.0),
            &k.cache,
        );
        let expected = (100.0 - 25.0 + wing_avg) * 65.0;
        assert!(
            (est - expected).abs() < 1e-3,
            "spread defined risk must include wing debit: got {est}, expected {expected}"
        );
    }

    #[test]
    fn zero_dte_option_delta_uses_actual_remaining_time_to_1530_ist() {
        let expiry = "2026-11-26";
        let mut reg = InstrumentRegistry::new();
        let itm_ce = Instrument::index_option("NIFTY", expiry, 25450.0, OptionRight::Ce, 65, 1755, Exchange::Nfo);
        reg.register(itm_ce.clone());
        let t_morning = ist_ymd_hms_to_ns(2026, 11, 26, 9, 30, 0);
        let t_late = ist_ymd_hms_to_ns(2026, 11, 26, 15, 15, 0); // 15 minutes left!
        let mut k = TradingKernel::new(policy(), t_morning, reg, false, 42);
        k.feed_event(KernelEvent::OptionChain(OptionChainSnapshotEvent {
            ts_event_ns: t_morning,
            underlying: "NIFTY".into(),
            expiry: expiry.into(),
            spot_price: FixedPrice::from_inr(25500.0),
            strikes: vec![],
        }));

        let d_morning = RiskEngine::option_delta(&itm_ce, 25500.0, t_morning, &k.cache);
        let d_late = RiskEngine::option_delta(&itm_ce, 25500.0, t_late, &k.cache);
        // 50 pts ITM call with 15 min left must have much higher delta (~0.85+) than with 6 hours left (~0.62)
        assert!(
            d_late > d_morning + 0.15 && d_late > 0.80,
            "expected steeper 0-DTE delta near expiry: morning={d_morning:.4}, late={d_late:.4}"
        );
    }

    #[test]
    fn shared_paper_policy_validator_enforces_all_sebi_and_safety_invariants() {
        let base = policy();
        assert!(base.validate_paper_execution().is_ok());

        let mut p = base.clone();
        p.mode = "live".into();
        assert!(p.validate_paper_execution().is_err());

        let mut p = base.clone();
        p.live_execution_enabled = true;
        assert!(p.validate_paper_execution().is_err());

        let mut p = base.clone();
        p.sebi_and_session.max_orders_per_second = 0;
        assert!(p.validate_paper_execution().is_err());
        p.sebi_and_session.max_orders_per_second = 9;
        assert!(p.validate_paper_execution().is_err());

        let mut p = base.clone();
        p.sebi_and_session.no_new_entries_ist = "15:15:00".into();
        assert!(p.validate_paper_execution().is_err());

        let mut p = base.clone();
        p.sebi_and_session.hard_flatten_ist = "15:18:00".into();
        assert!(p.validate_paper_execution().is_err());

        let mut p = base.clone();
        p.sebi_and_session.stale_feed_timeout_sec = 0.0;
        assert!(p.validate_paper_execution().is_err());
        p.sebi_and_session.stale_feed_timeout_sec = 15.0;
        assert!(p.validate_paper_execution().is_err());
        p.sebi_and_session.stale_feed_timeout_sec = f64::NAN;
        assert!(p.validate_paper_execution().is_err());

        let mut p = base.clone();
        p.sebi_and_session.fat_finger_price_collar_pct = -1.0;
        assert!(p.validate_paper_execution().is_err());

        let mut p = base.clone();
        p.books
            .get_mut("index_fno")
            .unwrap()
            .require_defined_risk_hedges_for_shorts = false;
        assert!(p.validate_paper_execution().is_err());

        let mut p = base.clone();
        p.books.get_mut("equity_mis").unwrap().daily_loss_limit_pct = f64::INFINITY;
        assert!(p.validate_paper_execution().is_err());

        // Policy::from_json_str must also reject invalid policies automatically.
        let mut raw_val: serde_json::Value =
            serde_json::from_str(include_str!("../../../../config/policy.json")).unwrap();
        raw_val["sebi_and_session"]["max_orders_per_second"] = serde_json::json!(10);
        assert!(Policy::from_json_str(&raw_val.to_string()).is_err());

        // Missing required book is rejected by validate_required_books AND returns structured
        // MISSING_POLICY_BOOK verdict in RiskEngine::evaluate instead of panicking.
        let mut fno_only = base.clone();
        fno_only.books.remove("equity_mis");
        assert!(fno_only.validate_required_books(&["index_fno"]).is_ok());
        assert!(fno_only.validate_required_books(&["equity_mis"]).is_err());

        let mut reg = InstrumentRegistry::new();
        let eq = Instrument::equity_mis("ICICIBANK", "INE090A01021", false);
        let eq_id = eq.canonical_id.clone();
        reg.register(eq);
        let t0 = crate::clock::ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);
        let mut k = TradingKernel::new(fno_only, t0, reg, true, 42);
        k.feed_event(KernelEvent::Tick(TickEvent {
            ts_event_ns: t0,
            instrument_id: eq_id.clone(),
            ltp: FixedPrice::from_inr(1200.0),
            bid: FixedPrice::from_inr(1199.95),
            ask: FixedPrice::from_inr(1200.05),
            bid_qty: 500,
            ask_qty: 500,
            volume: 10_000,
            oi: 0,
            iv: None,
            delta: None,
        }));
        let verdict = k.risk.evaluate(
            &OrderIntentCommand {
                ts_ns: t0,
                strategy_id: "test".into(),
                instrument_id: eq_id,
                side: Side::Buy,
                qty: 5,
                order_type: crate::orders::OrderType::Limit,
                limit_price: FixedPrice::from_inr(1201.0),
                trigger_price: None,
                stop_loss_price: None,
                reduce_only: false,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: "missing-book".into(),
            },
            &k.clock,
            &k.cache,
        );
        assert!(!verdict.approved);
        assert_eq!(verdict.reason, "MISSING_POLICY_BOOK:equity_mis");
    }

    #[test]
    fn sebi_exact_8_ops_boundary_rejects_9th_at_999_999_999_ns_and_approves_at_1s() {
        let mut pol = policy();
        // Raise OPM ceiling so only the exact 1-second SEBI 8 OPS window is under test.
        pol.sebi_and_session.max_orders_per_minute = 500;
        let mut reg = InstrumentRegistry::new();
        let eq = Instrument::equity_mis("ICICIBANK", "INE090A01021", false);
        let eq_id = eq.canonical_id.clone();
        reg.register(eq);

        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);
        let mut k = TradingKernel::new(pol, t0, reg, false, 42);
        let feed_eq = |k: &mut TradingKernel, ts: i64| {
            k.feed_event(KernelEvent::Tick(TickEvent {
                ts_event_ns: ts,
                instrument_id: eq_id.clone(),
                ltp: FixedPrice::from_inr(100.0),
                bid: FixedPrice::from_inr(99.95),
                ask: FixedPrice::from_inr(100.05),
                bid_qty: 10_000,
                ask_qty: 10_000,
                volume: 100_000,
                oi: 0,
                iv: None,
                delta: None,
            }));
        };
        feed_eq(&mut k, t0);

        let mk_cmd = |ts: i64| OrderIntentCommand {
            ts_ns: ts,
            strategy_id: "ops_boundary".into(),
            instrument_id: eq_id.clone(),
            side: Side::Buy,
            qty: 1,
            order_type: OrderType::Limit,
            limit_price: FixedPrice::from_inr(100.05),
            trigger_price: None,
            stop_loss_price: Some(FixedPrice::from_inr(99.5)),
            reduce_only: false,
            has_protective_hedge: false,
            is_emergency_flatten: false,
            basket_id: None,
            tag: "OPS_BOUNDARY".into(),
        };

        // 1. Burst of 8 orders at exact timestamp t0 -> all 8 approved.
        for i in 0..8 {
            let v = k.risk.evaluate(&mk_cmd(t0), &k.clock, &k.cache);
            assert!(v.approved, "order #{i} at t0 should be approved: {}", v.reason);
        }

        // 2. 9th order at t0 + 999_999_999 ns (1 ns shy of 1 second) MUST be rejected!
        let t_just_before = t0 + (NS_PER_SEC - 1);
        k.clock.advance_to(t_just_before).unwrap();
        let v_9th_early = k.risk.evaluate(&mk_cmd(t_just_before), &k.clock, &k.cache);
        assert!(
            !v_9th_early.approved,
            "9th order at t0 + 999_999_999 ns must be rejected"
        );
        assert!(
            v_9th_early.reason.starts_with("SEBI_OPS_THROTTLE_EXCEEDED"),
            "unexpected rejection reason: {}",
            v_9th_early.reason
        );

        // 3. 9th order at exact t0 + 1_000_000_000 ns MUST be approved!
        let t_exact_1s = t0 + NS_PER_SEC;
        k.clock.advance_to(t_exact_1s).unwrap();
        let v_9th_exact = k.risk.evaluate(&mk_cmd(t_exact_1s), &k.clock, &k.cache);
        assert!(
            v_9th_exact.approved,
            "9th order at t0 + 1_000_000_000 ns must be approved: {}",
            v_9th_exact.reason
        );

        // 4. Seeded staggered sliding-window check: fill remaining 7 slots across [t_exact_1s + 100ms..700ms],
        // verify 9th is blocked at t_exact_1s + 999_999_999 ns and opens 1 slot at t_exact_1s + 1_000_000_000 ns,
        // then blocks again at +1_099_999_999 ns until +1_100_000_000 ns!
        for step in 1..=7i64 {
            let ts = t_exact_1s + step * 100_000_000;
            k.clock.advance_to(ts).unwrap();
            let v = k.risk.evaluate(&mk_cmd(ts), &k.clock, &k.cache);
            assert!(v.approved, "staggered slot #{step} must approve: {}", v.reason);
        }
        let t_slide_block = t_exact_1s + (NS_PER_SEC - 1);
        k.clock.advance_to(t_slide_block).unwrap();
        let v_sb = k.risk.evaluate(&mk_cmd(t_slide_block), &k.clock, &k.cache);
        assert!(!v_sb.approved && v_sb.reason.starts_with("SEBI_OPS_THROTTLE_EXCEEDED"));

        let t_slide_open = t_exact_1s + NS_PER_SEC;
        k.clock.advance_to(t_slide_open).unwrap();
        assert!(k.risk.evaluate(&mk_cmd(t_slide_open), &k.clock, &k.cache).approved);

        // Next slot should NOT open until t_exact_1s + 100ms + 1s!
        let t_slide_block_2 = t_exact_1s + 100_000_000 + (NS_PER_SEC - 1);
        k.clock.advance_to(t_slide_block_2).unwrap();
        let v_sb2 = k.risk.evaluate(&mk_cmd(t_slide_block_2), &k.clock, &k.cache);
        assert!(!v_sb2.approved && v_sb2.reason.starts_with("SEBI_OPS_THROTTLE_EXCEEDED"));

        let t_slide_open_2 = t_exact_1s + 100_000_000 + NS_PER_SEC;
        k.clock.advance_to(t_slide_open_2).unwrap();
        assert!(k.risk.evaluate(&mk_cmd(t_slide_open_2), &k.clock, &k.cache).approved);
    }

    #[test]
    fn policy_parses_planned_fee_profile_defaults_and_rejects_unknown() {
        let p = policy();
        assert_eq!(p.planned_fee_profile, FeeProfile::KotakApiZero);

        let mut raw_val: serde_json::Value =
            serde_json::from_str(include_str!("../../../../config/policy.json")).unwrap();
        raw_val.as_object_mut().unwrap().remove("planned_fee_profile");
        let p_default = Policy::from_json_str(&raw_val.to_string()).unwrap();
        assert_eq!(p_default.planned_fee_profile, FeeProfile::Zerodha20);

        raw_val["planned_fee_profile"] = serde_json::json!("invalid_broker");
        assert!(Policy::from_json_str(&raw_val.to_string()).is_err());
    }
}
