//! Exact 2026 Indian intraday (Equity MIS) and Index F&O statutory charges,
//! multi-broker fee profiles (`zerodha_20`, `kotak_api_zero`, `shoonya_5`), & margins.

use crate::instruments::{Exchange, Instrument, Segment, Side};
use crate::money::FixedPrice;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum FeeProfile {
    #[default]
    #[serde(rename = "zerodha_20")]
    Zerodha20,
    #[serde(rename = "kotak_api_zero")]
    KotakApiZero,
    #[serde(rename = "shoonya_5")]
    Shoonya5,
}

impl FeeProfile {
    pub fn from_name(name: &str) -> Result<Self, String> {
        match name.trim().to_ascii_lowercase().as_str() {
            "zerodha_20" => Ok(Self::Zerodha20),
            "kotak_api_zero" => Ok(Self::KotakApiZero),
            "shoonya_5" => Ok(Self::Shoonya5),
            other => Err(format!("Unsupported fee profile: {other}")),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Zerodha20 => "zerodha_20",
            Self::KotakApiZero => "kotak_api_zero",
            Self::Shoonya5 => "shoonya_5",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct FeeBreakdown {
    pub turnover: f64,
    pub brokerage: f64,
    pub stt: f64,
    pub exchange_txn: f64,
    pub sebi_fee: f64,
    pub stamp_duty: f64,
    pub gst: f64,
}

impl FeeBreakdown {
    pub fn total(&self) -> f64 {
        let sum = self.brokerage
            + self.stt
            + self.exchange_txn
            + self.sebi_fee
            + self.stamp_duty
            + self.gst;
        (sum * 10_000.0).round() / 10_000.0
    }
}

fn round4(v: f64) -> f64 {
    (v * 10_000.0).round() / 10_000.0
}

fn compute_brokerage(segment: Segment, turnover: f64, profile: FeeProfile) -> f64 {
    let cap = match profile {
        FeeProfile::KotakApiZero => return 0.0,
        FeeProfile::Zerodha20 => 20.0,
        FeeProfile::Shoonya5 => 5.0,
    };
    match segment {
        Segment::EquityMis | Segment::IndexFuture => (turnover * 0.0003).min(cap),
        Segment::IndexOption => cap,
    }
}

/// Exact 2026 Indian leg charges using the default Zerodha ₹20 profile.
pub fn compute_leg_charges(
    inst: &Instrument,
    side: Side,
    qty: i64,
    price: FixedPrice,
    exercised_intrinsic_inr: f64,
) -> FeeBreakdown {
    compute_leg_charges_with_profile(
        inst,
        side,
        qty,
        price,
        exercised_intrinsic_inr,
        FeeProfile::Zerodha20,
    )
}

/// Exact 2026 Indian leg charges for an explicit broker `FeeProfile`.
pub fn compute_leg_charges_with_profile(
    inst: &Instrument,
    side: Side,
    qty: i64,
    price: FixedPrice,
    exercised_intrinsic_inr: f64,
    profile: FeeProfile,
) -> FeeBreakdown {
    compute_incremental_leg_charges_with_profile(
        inst,
        side,
        qty,
        price,
        exercised_intrinsic_inr,
        profile,
        0.0,
        0.0,
    )
}

/// Exact 2026 Indian leg charges for one (possibly partial) fill of an order, charging
/// flat option brokerage once per order and percentage-capped equity/futures brokerage
/// incrementally across cumulative executed order turnover.
#[allow(clippy::too_many_arguments)]
pub fn compute_incremental_leg_charges_with_profile(
    inst: &Instrument,
    side: Side,
    qty: i64,
    price: FixedPrice,
    exercised_intrinsic_inr: f64,
    profile: FeeProfile,
    prior_order_turnover: f64,
    prior_order_brokerage: f64,
) -> FeeBreakdown {
    assert!(qty > 0 && price.0 >= 0, "invalid fill parameters");
    let turnover = (qty as f64) * price.to_inr();
    let sebi_fee = turnover * 1e-6; // ₹10 / Cr
    let prev_turnover = prior_order_turnover.max(0.0);
    let prev_brokerage = prior_order_brokerage.max(0.0);
    let cum_brokerage = compute_brokerage(inst.segment, prev_turnover + turnover, profile);
    let brokerage = (cum_brokerage - prev_brokerage).max(0.0);

    let (stt, exchange_txn, stamp_duty) = match inst.segment {
        Segment::EquityMis => {
            let stt = if side == Side::Sell { turnover * 0.00025 } else { 0.0 };
            let exch_rate = if inst.exchange == Exchange::Nse { 0.0000307 } else { 0.0000375 };
            let stamp = if side == Side::Buy { turnover * 0.00003 } else { 0.0 };
            (stt, turnover * exch_rate, stamp)
        }
        Segment::IndexFuture => {
            let stt = if side == Side::Sell { turnover * 0.0005 } else { 0.0 };
            let exch_rate = if inst.exchange == Exchange::Nfo { 0.0000183 } else { 0.0 };
            let stamp = if side == Side::Buy { turnover * 0.00002 } else { 0.0 };
            (stt, turnover * exch_rate, stamp)
        }
        Segment::IndexOption => {
            let stt = if exercised_intrinsic_inr > 0.0 && side == Side::Buy {
                (qty as f64) * exercised_intrinsic_inr * 0.0015
            } else if side == Side::Sell {
                turnover * 0.0015
            } else {
                0.0
            };
            let exch_rate = if inst.exchange == Exchange::Nfo { 0.0003553 } else { 0.000325 };
            let stamp = if side == Side::Buy { turnover * 0.00003 } else { 0.0 };
            (stt, turnover * exch_rate, stamp)
        }
    };

    let gst = 0.18 * (brokerage + exchange_txn + sebi_fee);
    FeeBreakdown {
        turnover: round4(turnover),
        brokerage: round4(brokerage),
        stt: round4(stt),
        exchange_txn: round4(exchange_txn),
        sebi_fee: round4(sebi_fee),
        stamp_duty: round4(stamp_duty),
        gst: round4(gst),
    }
}

/// Conservative Indian SEBI-compliant margin estimator.
pub fn estimate_required_margin(
    inst: &Instrument,
    side: Side,
    qty: i64,
    price: FixedPrice,
    spot_price: FixedPrice,
    equity_mis_leverage: f64,
    is_expiry_day: bool,
    has_protective_hedge: bool,
) -> f64 {
    let q = qty as f64;
    let p = price.to_inr();
    match inst.segment {
        Segment::EquityMis => {
            let lev = equity_mis_leverage.clamp(1.0, 5.0);
            ((q * p / lev) * 100.0).round() / 100.0
        }
        Segment::IndexOption => {
            if side == Side::Buy {
                ((q * p) * 100.0).round() / 100.0 // 100% upfront buyer premium
            } else {
                let ref_spot = if spot_price.is_positive() {
                    spot_price.to_inr()
                } else {
                    inst.strike.map(|k| k.to_inr()).unwrap_or(p)
                };
                let notional = q * ref_spot;
                let base_rate = 0.11 + if is_expiry_day { 0.02 } else { 0.0 };
                let eff = if has_protective_hedge { base_rate * 0.35 } else { base_rate };
                ((notional * eff) * 100.0).round() / 100.0
            }
        }
        Segment::IndexFuture => ((q * p * 0.12) * 100.0).round() / 100.0,
    }
}

/// Maximum accepted `FixedPrice` integer value (₹1e11 = 100 billion INR per unit)
/// to prevent `i64` / `f64` overflow in turnover and margin calculations.
pub const MAX_SCALED_PRICE: i64 = 1_000_000_000_000_000;

/// Checked 2026 Indian leg charges rejecting invalid/non-finite/out-of-range inputs before computation.
#[allow(clippy::too_many_arguments)]
pub fn compute_incremental_leg_charges_checked(
    inst: &Instrument,
    side: Side,
    qty: i64,
    price: FixedPrice,
    exercised_intrinsic_inr: f64,
    profile: FeeProfile,
    prior_order_turnover: f64,
    prior_order_brokerage: f64,
) -> Result<FeeBreakdown, String> {
    if qty <= 0 {
        return Err(format!("qty must be > 0 (got {qty})"));
    }
    if price.0 < 0 || price.0 > MAX_SCALED_PRICE {
        return Err(format!(
            "price_scaled must be in 0..={MAX_SCALED_PRICE} (got {})",
            price.0
        ));
    }
    if !exercised_intrinsic_inr.is_finite() || exercised_intrinsic_inr < 0.0 {
        return Err(format!(
            "exercised_intrinsic_inr must be finite and >= 0 (got {exercised_intrinsic_inr})"
        ));
    }
    if !prior_order_turnover.is_finite() || prior_order_turnover < 0.0 || prior_order_turnover > 1e15 {
        return Err(format!(
            "prior_order_turnover must be finite and in [0, 1e15] (got {prior_order_turnover})"
        ));
    }
    if !prior_order_brokerage.is_finite() || prior_order_brokerage < 0.0 {
        return Err(format!(
            "prior_order_brokerage must be finite and >= 0 (got {prior_order_brokerage})"
        ));
    }
    // Validate prior-fill brokerage consistency against prior cumulative turnover:
    // - Zero prior turnover MUST have strictly zero prior brokerage (never suppress first-fill fees).
    // - Positive prior turnover MUST match expected cumulative brokerage within documented
    //   rounding tolerance (₹0.0005 to accommodate multi-partial-fill 4-decimal rounding).
    if prior_order_turnover == 0.0 {
        let flat_zero_brok = round4(compute_brokerage(inst.segment, 0.0, profile));
        let valid_zero_prior = prior_order_brokerage == 0.0
            || (inst.segment == Segment::IndexOption
                && (prior_order_brokerage - flat_zero_brok).abs() <= 5e-4);
        if !valid_zero_prior {
            return Err(format!(
                "inconsistent prior fill state: prior_order_brokerage={prior_order_brokerage} invalid when prior_order_turnover=0.0 for segment={:?}, profile={}",
                inst.segment,
                profile.as_str()
            ));
        }
    } else {
        let expected_prior = round4(compute_brokerage(inst.segment, prior_order_turnover, profile));
        if (prior_order_brokerage - expected_prior).abs() > 5e-4 {
            return Err(format!(
                "inconsistent prior fill state: prior_order_brokerage={prior_order_brokerage} does not match expected {expected_prior} for segment={:?}, profile={}, prior_order_turnover={prior_order_turnover}",
                inst.segment,
                profile.as_str()
            ));
        }
    }
    let turnover = (qty as f64) * price.to_inr();
    if !turnover.is_finite() || !(prior_order_turnover + turnover).is_finite() {
        return Err("computed turnover is not finite".into());
    }
    Ok(compute_incremental_leg_charges_with_profile(
        inst,
        side,
        qty,
        price,
        exercised_intrinsic_inr,
        profile,
        prior_order_turnover,
        prior_order_brokerage,
    ))
}

/// Checked SEBI-compliant margin estimator rejecting invalid/non-finite/out-of-range inputs.
#[allow(clippy::too_many_arguments)]
pub fn estimate_required_margin_checked(
    inst: &Instrument,
    side: Side,
    qty: i64,
    price: FixedPrice,
    spot_price: FixedPrice,
    equity_mis_leverage: f64,
    is_expiry_day: bool,
    has_protective_hedge: bool,
) -> Result<f64, String> {
    if qty <= 0 {
        return Err(format!("qty must be > 0 (got {qty})"));
    }
    if price.0 <= 0 || price.0 > MAX_SCALED_PRICE {
        return Err(format!(
            "price_scaled must be in 1..={MAX_SCALED_PRICE} (got {})",
            price.0
        ));
    }
    if spot_price.0 < 0 || spot_price.0 > MAX_SCALED_PRICE {
        return Err(format!(
            "spot_price_scaled must be in 0..={MAX_SCALED_PRICE} (got {})",
            spot_price.0
        ));
    }
    if !equity_mis_leverage.is_finite() || equity_mis_leverage <= 0.0 {
        return Err(format!(
            "equity_mis_leverage must be finite and > 0 (got {equity_mis_leverage})"
        ));
    }
    let m = estimate_required_margin(
        inst,
        side,
        qty,
        price,
        spot_price,
        equity_mis_leverage,
        is_expiry_day,
        has_protective_hedge,
    );
    if !m.is_finite() {
        return Err("computed margin is not finite".into());
    }
    Ok(m)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::instruments::OptionRight;

    #[test]
    fn fee_profiles_zerodha_kotak_shoonya_math() {
        let eq = Instrument::equity_mis("ICICIBANK", "INE090A01021", false);
        let opt = Instrument::index_option(
            "NIFTY",
            "2026-11-26",
            25600.0,
            OptionRight::Ce,
            65,
            1755,
            Exchange::Nfo,
        );
        let fut = Instrument::index_future("NIFTY", "2026-11-26", 65, 1755, Exchange::Nfo);

        // Options: Zerodha = 20, Kotak API = 0, Shoonya = 5; statutory identical; GST adjusts on brokerage.
        let z_opt = compute_leg_charges_with_profile(
            &opt,
            Side::Sell,
            65,
            FixedPrice::from_inr(100.0),
            0.0,
            FeeProfile::Zerodha20,
        );
        let k_opt = compute_leg_charges_with_profile(
            &opt,
            Side::Sell,
            65,
            FixedPrice::from_inr(100.0),
            0.0,
            FeeProfile::KotakApiZero,
        );
        let s_opt = compute_leg_charges_with_profile(
            &opt,
            Side::Sell,
            65,
            FixedPrice::from_inr(100.0),
            0.0,
            FeeProfile::Shoonya5,
        );
        assert_eq!(z_opt.brokerage, 20.0);
        assert_eq!(k_opt.brokerage, 0.0);
        assert_eq!(s_opt.brokerage, 5.0);
        assert_eq!(z_opt.stt, k_opt.stt);
        assert_eq!(z_opt.exchange_txn, k_opt.exchange_txn);
        assert_eq!(z_opt.sebi_fee, k_opt.sebi_fee);
        assert_eq!(z_opt.stamp_duty, k_opt.stamp_duty);
        assert!(((z_opt.total() - k_opt.total()) - 23.6).abs() < 1e-4); // 20 + 18% GST = 23.60
        assert!(((s_opt.total() - k_opt.total()) - 5.9).abs() < 1e-4); // 5 + 18% GST = 5.90

        // Equity MIS (turnover = 100 * 1600 = 160,000 -> 0.03% = 48 -> capped at 20 / 0 / 5)
        let z_eq = compute_leg_charges_with_profile(
            &eq,
            Side::Buy,
            100,
            FixedPrice::from_inr(1600.0),
            0.0,
            FeeProfile::Zerodha20,
        );
        let k_eq = compute_leg_charges_with_profile(
            &eq,
            Side::Buy,
            100,
            FixedPrice::from_inr(1600.0),
            0.0,
            FeeProfile::KotakApiZero,
        );
        let s_eq = compute_leg_charges_with_profile(
            &eq,
            Side::Buy,
            100,
            FixedPrice::from_inr(1600.0),
            0.0,
            FeeProfile::Shoonya5,
        );
        assert_eq!(z_eq.brokerage, 20.0);
        assert_eq!(k_eq.brokerage, 0.0);
        assert_eq!(s_eq.brokerage, 5.0);

        // Small Equity MIS (turnover = 10 * 1000 = 10,000 -> 0.03% = 3.0 < 5.0 cap)
        let s_eq_small = compute_leg_charges_with_profile(
            &eq,
            Side::Buy,
            10,
            FixedPrice::from_inr(1000.0),
            0.0,
            FeeProfile::Shoonya5,
        );
        assert!((s_eq_small.brokerage - 3.0).abs() < 1e-4);

        // Index Futures: Kotak = 0, Shoonya = 5
        let k_fut = compute_leg_charges_with_profile(
            &fut,
            Side::Sell,
            65,
            FixedPrice::from_inr(25600.0),
            0.0,
            FeeProfile::KotakApiZero,
        );
        let s_fut = compute_leg_charges_with_profile(
            &fut,
            Side::Sell,
            65,
            FixedPrice::from_inr(25600.0),
            0.0,
            FeeProfile::Shoonya5,
        );
        assert_eq!(k_fut.brokerage, 0.0);
        assert_eq!(s_fut.brokerage, 5.0);

        // String roundtrip & default parity
        assert_eq!(FeeProfile::from_name("kotak_api_zero").unwrap(), FeeProfile::KotakApiZero);
        assert_eq!(FeeProfile::from_name("shoonya_5").unwrap(), FeeProfile::Shoonya5);
        assert_eq!(FeeProfile::from_name("zerodha_20").unwrap(), FeeProfile::Zerodha20);
        assert!(FeeProfile::from_name("unknown").is_err());
        let def_opt = compute_leg_charges(&opt, Side::Sell, 65, FixedPrice::from_inr(100.0), 0.0);
        assert_eq!(def_opt.total(), z_opt.total());
    }

    #[test]
    fn incremental_partial_fills_and_checked_bounds() {
        let eq = Instrument::equity_mis("ICICIBANK", "INE090A01021", false);
        let opt = Instrument::index_option(
            "NIFTY",
            "2026-11-26",
            25600.0,
            OptionRight::Ce,
            65,
            1755,
            Exchange::Nfo,
        );

        // Equity MIS partial fill partition sums to the exact single-fill brokerage cap (₹20 / ₹5 / ₹0)
        for profile in [
            FeeProfile::Zerodha20,
            FeeProfile::KotakApiZero,
            FeeProfile::Shoonya5,
        ] {
            let full = compute_incremental_leg_charges_checked(
                &eq,
                Side::Buy,
                100,
                FixedPrice::from_inr(1000.0),
                0.0,
                profile,
                0.0,
                0.0,
            )
            .unwrap();
            let p1 = compute_incremental_leg_charges_checked(
                &eq,
                Side::Buy,
                40,
                FixedPrice::from_inr(1000.0),
                0.0,
                profile,
                0.0,
                0.0,
            )
            .unwrap();
            let p2 = compute_incremental_leg_charges_checked(
                &eq,
                Side::Buy,
                60,
                FixedPrice::from_inr(1000.0),
                0.0,
                profile,
                p1.turnover,
                p1.brokerage,
            )
            .unwrap();
            assert!(((p1.brokerage + p2.brokerage) - full.brokerage).abs() < 1e-4);
            assert!(((p1.total() + p2.total()) - full.total()).abs() < 1e-3);

            // Option flat brokerage charged strictly once across partial fills
            let o1 = compute_incremental_leg_charges_checked(
                &opt,
                Side::Sell,
                65,
                FixedPrice::from_inr(100.0),
                0.0,
                profile,
                0.0,
                0.0,
            )
            .unwrap();
            let o2 = compute_incremental_leg_charges_checked(
                &opt,
                Side::Sell,
                65,
                FixedPrice::from_inr(100.0),
                0.0,
                profile,
                o1.turnover,
                o1.brokerage,
            )
            .unwrap();
            assert_eq!(o2.brokerage, 0.0);
        }

        // Checked bounds reject invalid inputs without panicking
        assert!(compute_incremental_leg_charges_checked(
            &eq,
            Side::Buy,
            0,
            FixedPrice::from_inr(100.0),
            0.0,
            FeeProfile::Zerodha20,
            0.0,
            0.0,
        )
        .is_err());
        assert!(compute_incremental_leg_charges_checked(
            &eq,
            Side::Buy,
            10,
            FixedPrice(-1),
            0.0,
            FeeProfile::Zerodha20,
            0.0,
            0.0,
        )
        .is_err());
        assert!(estimate_required_margin_checked(
            &eq,
            Side::Buy,
            10,
            FixedPrice::ZERO,
            FixedPrice::ZERO,
            3.0,
            false,
            false,
        )
        .is_err());

        // Documented half-away-from-zero rounding boundaries:
        // 1. Price conversion: ₹1.03125 -> FixedPrice(10313)
        assert_eq!(FixedPrice::from_inr(1.03125).0, 10_313);
        // 2. Fee component: ₹1 NSE Equity MIS sell STT = 1 * 0.00025 -> ₹0.0003
        let tiny_sell = compute_incremental_leg_charges_checked(
            &eq,
            Side::Sell,
            1,
            FixedPrice::from_inr(1.0),
            0.0,
            FeeProfile::Zerodha20,
            0.0,
            0.0,
        )
        .unwrap();
        assert_eq!(tiny_sell.stt, 0.0003);
        // 3. Margin rounding: ₹0.005 -> ₹0.01 (half-away-from-zero to 2 decimals)
        let tiny_margin = estimate_required_margin_checked(
            &opt,
            Side::Buy,
            1,
            FixedPrice::from_inr(0.005),
            FixedPrice::ZERO,
            3.0,
            false,
            false,
        )
        .unwrap();
        assert_eq!(tiny_margin, 0.01);

        // Inconsistent prior-fill history MUST be rejected:
        // - Zero prior turnover with non-zero prior brokerage (would silently suppress 1st-fill brokerage)
        assert!(compute_incremental_leg_charges_checked(
            &eq,
            Side::Buy,
            100,
            FixedPrice::from_inr(1000.0),
            0.0,
            FeeProfile::Zerodha20,
            0.0,
            20.0,
        )
        .is_err());
        // - Mismatched equity prior brokerage (₹10,000 turnover -> expected ₹3.00, not ₹20.00)
        assert!(compute_incremental_leg_charges_checked(
            &eq,
            Side::Buy,
            10,
            FixedPrice::from_inr(1000.0),
            0.0,
            FeeProfile::Zerodha20,
            10_000.0,
            20.0,
        )
        .is_err());
        // - Mismatched option prior brokerage (positive prior turnover -> expected ₹20.00, not ₹0.00)
        assert!(compute_incremental_leg_charges_checked(
            &opt,
            Side::Sell,
            65,
            FixedPrice::from_inr(100.0),
            0.0,
            FeeProfile::Zerodha20,
            6500.0,
            0.0,
        )
        .is_err());
    }
}
