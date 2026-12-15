//! Pure-Rust Black-76 option pricing, Greeks, and bisection implied volatility solver.

use crate::instruments::OptionRight;
use serde::{Deserialize, Serialize};
use std::f64::consts::PI;

/// Sun/Cody IEEE-754 double-precision `erf(x)` (max error < 1e-15, zero external crates),
/// matching `libm::erf` / Python `math.erf` cleanly for Black-76 pricing parity.
fn erf_exact(x: f64) -> f64 {
    if x == 0.0 {
        return 0.0;
    }
    let sign = if x < 0.0 { -1.0 } else { 1.0 };
    let ax = x.abs();
    if ax >= 6.0 {
        return sign;
    }
    // Rational Chebyshev approximation (W. J. Cody, Math. Comp. 23 (1969), 631-637)
    if ax <= 0.46875 {
        const A: [f64; 5] = [
            3.16112374387056560e00,
            1.13864154151050156e02,
            3.77485237685302021e02,
            3.20937758913846947e03,
            1.85777706184603153e-1,
        ];
        const B: [f64; 4] = [
            2.36012909523441209e01,
            2.44024637934444173e02,
            1.28261652607737228e03,
            2.84423683343917062e03,
        ];
        let ysq = ax * ax;
        let mut xnum = A[4] * ysq;
        let mut xden = ysq;
        for i in 0..3 {
            xnum = (xnum + A[i]) * ysq;
            xden = (xden + B[i]) * ysq;
        }
        return sign * ax * (xnum + A[3]) / (xden + B[3]);
    }
    let erfc_val = if ax <= 4.0 {
        const C: [f64; 9] = [
            5.64188496988670089e-1,
            8.88314979438837594e00,
            6.61191906371416295e01,
            2.98635138197400131e02,
            8.81952221241769090e02,
            1.71204761263407058e03,
            2.05107837782607147e03,
            1.23033935479799725e03,
            2.15311535474403846e-8,
        ];
        const D: [f64; 8] = [
            1.57449261107098347e01,
            1.17693950891312499e02,
            5.37181101862009858e02,
            1.62138957456669019e03,
            3.29079923573345963e03,
            4.36261909014324716e03,
            3.43936767414372164e03,
            1.23033935480374942e03,
        ];
        let mut xnum = C[8] * ax;
        let mut xden = ax;
        for i in 0..7 {
            xnum = (xnum + C[i]) * ax;
            xden = (xden + D[i]) * ax;
        }
        let res = (xnum + C[7]) / (xden + D[7]);
        let ysq = (ax * 16.0).trunc() / 16.0;
        let del = (ax - ysq) * (ax + ysq);
        (-ysq * ysq).exp() * (-del).exp() * res
    } else {
        const P: [f64; 6] = [
            3.05326634961232344e-1,
            3.60344899949804439e-1,
            1.25781726111229246e-1,
            1.60837851487422766e-2,
            6.58749161529837803e-4,
            1.63153871373020978e-2,
        ];
        const Q: [f64; 5] = [
            2.56852019228982242e00,
            1.87295284992346047e00,
            5.27905102951428412e-1,
            6.05183413124413191e-2,
            2.33520497626869185e-3,
        ];
        let ysq = 1.0 / (ax * ax);
        let mut xnum = P[5] * ysq;
        let mut xden = ysq;
        for i in 0..4 {
            xnum = (xnum + P[i]) * ysq;
            xden = (xden + Q[i]) * ysq;
        }
        let inv_sqrt_pi = 0.5641895835477562869480794515607725858;
        let res = ysq * (xnum + P[4]) / (xden + Q[4]);
        let res = (inv_sqrt_pi - res) / ax;
        let ysq_t = (ax * 16.0).trunc() / 16.0;
        let del = (ax - ysq_t) * (ax + ysq_t);
        (-ysq_t * ysq_t).exp() * (-del).exp() * res
    };
    sign * (1.0 - erfc_val)
}

#[inline]
fn norm_cdf(x: f64) -> f64 {
    0.5 * (1.0 + erf_exact(x / std::f64::consts::SQRT_2))
}

#[inline]
fn norm_pdf(x: f64) -> f64 {
    (-0.5 * x * x).exp() / (2.0 * PI).sqrt()
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Greeks {
    pub price: f64,
    pub iv: f64,
    pub delta: f64,
    pub gamma: f64,
    pub theta_per_day: f64,
    pub vega_per_1pct: f64,
}

const MIN_TTE_YEARS: f64 = 1e-12;
const MIN_IV: f64 = 1e-4;

pub fn black76_greeks(
    forward: f64,
    strike: f64,
    tte_years: f64,
    iv: f64,
    right: OptionRight,
    rate: f64,
) -> Greeks {
    let t = tte_years.max(MIN_TTE_YEARS);
    let sigma = iv.max(MIN_IV);
    let df = (-rate * t).exp();
    let sqrt_t = t.sqrt();
    let d1 = ((forward / strike).ln() + 0.5 * sigma * sigma * t) / (sigma * sqrt_t);
    let d2 = d1 - sigma * sqrt_t;
    let pdf_d1 = norm_pdf(d1);

    let (price, delta) = match right {
        OptionRight::Ce => (
            df * (forward * norm_cdf(d1) - strike * norm_cdf(d2)),
            df * norm_cdf(d1),
        ),
        OptionRight::Pe => (
            df * (strike * norm_cdf(-d2) - forward * norm_cdf(-d1)),
            -df * norm_cdf(-d1),
        ),
    };
    let gamma = (df * pdf_d1) / (forward * sigma * sqrt_t);
    let vega_raw = df * forward * pdf_d1 * sqrt_t;
    let theta_annual = -(df * forward * pdf_d1 * sigma) / (2.0 * sqrt_t) + rate * price;

    Greeks {
        price: price.max(0.0),
        iv: sigma,
        delta,
        gamma,
        theta_per_day: theta_annual / 365.0,
        vega_per_1pct: vega_raw / 100.0,
    }
}

pub fn black76_raw_price(
    forward: f64,
    strike: f64,
    tte_years: f64,
    iv: f64,
    right: OptionRight,
    rate: f64,
) -> f64 {
    let t = tte_years.max(MIN_TTE_YEARS);
    let sigma = iv.max(MIN_IV);
    let df = (-rate * t).exp();
    let sqrt_t = t.sqrt();
    let d1 = ((forward / strike).ln() + 0.5 * sigma * sigma * t) / (sigma * sqrt_t);
    let d2 = d1 - sigma * sqrt_t;
    match right {
        OptionRight::Ce => (df * (forward * norm_cdf(d1) - strike * norm_cdf(d2))).max(0.0),
        OptionRight::Pe => (df * (strike * norm_cdf(-d2) - forward * norm_cdf(-d1))).max(0.0),
    }
}

pub fn implied_volatility_black76(
    option_price: f64,
    forward: f64,
    strike: f64,
    tte_years: f64,
    right: OptionRight,
    rate: f64,
) -> Option<f64> {
    if !option_price.is_finite()
        || !forward.is_finite()
        || !strike.is_finite()
        || !tte_years.is_finite()
        || !rate.is_finite()
        || option_price <= 0.0
        || forward <= 0.0
        || strike <= 0.0
        || tte_years <= 0.0
    {
        return None;
    }
    let df = (-rate * tte_years).exp();
    if !df.is_finite() || df <= 0.0 {
        return None;
    }
    let (intrinsic, upper_bound) = match right {
        OptionRight::Ce => (df * (forward - strike).max(0.0), df * forward),
        OptionRight::Pe => (df * (strike - forward).max(0.0), df * strike),
    };
    if !intrinsic.is_finite() || !upper_bound.is_finite() {
        return None;
    }
    // Strict no-arbitrage bounds: with positive time to expiry and positive volatility,
    // a Black-76 option price must lie strictly between discounted intrinsic and upper bound.
    if option_price <= intrinsic || option_price >= upper_bound {
        return None;
    }
    let mut lo = 0.005;
    let mut hi = 3.0;
    let lo_price = black76_raw_price(forward, strike, tte_years, lo, right, rate);
    let hi_price = black76_raw_price(forward, strike, tte_years, hi, right, rate);
    if !lo_price.is_finite() || !hi_price.is_finite() {
        return None;
    }
    // Reject numerically flat brackets where price is indistinguishable across [lo, hi]
    // (e.g., deep ITM/OTM options 1 second before expiry where IV is unidentifiable).
    let min_bracket_span = (1e-9 * option_price.max(1.0)).max(1e-12);
    if hi_price - lo_price <= min_bracket_span {
        return None;
    }
    // Strict solver bracket check BEFORE applying any convergence tolerance.
    if option_price < lo_price || option_price > hi_price {
        return None;
    }
    let iv_tol = 1e-12;
    let price_tol = (1e-9 * option_price.max(1.0)).max(1e-10);
    for _ in 0..100 {
        let mid = 0.5 * (lo + hi);
        let val = black76_raw_price(forward, strike, tte_years, mid, right, rate);
        if !val.is_finite() {
            return None;
        }
        let diff = val - option_price;
        if diff.abs() <= price_tol || (hi - lo) <= iv_tol {
            break;
        }
        if diff > 0.0 {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    let mid = 0.5 * (lo + hi);
    let final_price = black76_raw_price(forward, strike, tte_years, mid, right, rate);
    let residual_tol = (1e-6 * option_price.max(1.0)).max(1e-7);
    if !final_price.is_finite() || (final_price - option_price).abs() > residual_tol {
        return None;
    }
    // Verify local identifiability around the root (reject numerically flat plateaus).
    let probe_lo = (mid - 1e-3).max(0.005);
    let probe_hi = (mid + 1e-3).min(3.0);
    let p_lo = black76_raw_price(forward, strike, tte_years, probe_lo, right, rate);
    let p_hi = black76_raw_price(forward, strike, tte_years, probe_hi, right, rate);
    if !p_lo.is_finite() || !p_hi.is_finite() || p_hi <= p_lo {
        return None;
    }
    Some(mid)
}

const MAX_GREEKS_PRICE_DOMAIN: f64 = 1e12;
const MAX_GREEKS_TTE_YEARS: f64 = 50.0;

fn validate_greeks_domain(
    forward: f64,
    strike: f64,
    tte_years: f64,
    rate: f64,
) -> Result<(), String> {
    if !forward.is_finite() || forward <= 0.0 || forward > MAX_GREEKS_PRICE_DOMAIN {
        return Err(format!(
            "forward must be finite and in (0, {MAX_GREEKS_PRICE_DOMAIN:e}] (got {forward})"
        ));
    }
    if !strike.is_finite() || strike <= 0.0 || strike > MAX_GREEKS_PRICE_DOMAIN {
        return Err(format!(
            "strike must be finite and in (0, {MAX_GREEKS_PRICE_DOMAIN:e}] (got {strike})"
        ));
    }
    if !tte_years.is_finite() || tte_years <= 0.0 || tte_years > MAX_GREEKS_TTE_YEARS {
        return Err(format!(
            "tte_years must be finite and in (0, {MAX_GREEKS_TTE_YEARS}] (got {tte_years})"
        ));
    }
    if !rate.is_finite() || !(-1.0..=1.0).contains(&rate) {
        return Err(format!("rate must be finite and in [-1.0, 1.0] (got {rate})"));
    }
    let df = (-rate * tte_years).exp();
    if !df.is_finite() || !(1e-12..=1e12).contains(&df) {
        return Err(format!("discount factor out of bounded domain (df={df})"));
    }
    Ok(())
}

/// Checked Black-76 pricing & Greeks rejecting non-finite or out-of-range inputs before calculation.
pub fn black76_greeks_checked(
    forward: f64,
    strike: f64,
    tte_years: f64,
    iv: f64,
    right: OptionRight,
    rate: f64,
) -> Result<Greeks, String> {
    validate_greeks_domain(forward, strike, tte_years, rate)?;
    if !iv.is_finite() || iv <= 0.0 || iv > 20.0 {
        return Err(format!("iv must be finite and in (0, 20] (got {iv})"));
    }
    let g = black76_greeks(forward, strike, tte_years, iv, right, rate);
    if !g.price.is_finite()
        || !g.delta.is_finite()
        || !g.gamma.is_finite()
        || !g.theta_per_day.is_finite()
        || !g.vega_per_1pct.is_finite()
    {
        return Err("non-finite Black-76 Greeks output".into());
    }
    Ok(g)
}

/// Checked Black-76 implied volatility solver that cleanly separates invalid inputs (`Err`)
/// from a valid quote with no root inside bounds (`Ok(None)`).
pub fn implied_volatility_black76_checked(
    option_price: f64,
    forward: f64,
    strike: f64,
    tte_years: f64,
    right: OptionRight,
    rate: f64,
) -> Result<Option<f64>, String> {
    if !option_price.is_finite() || option_price <= 0.0 || option_price > MAX_GREEKS_PRICE_DOMAIN {
        return Err(format!(
            "option_price must be finite and in (0, {MAX_GREEKS_PRICE_DOMAIN:e}] (got {option_price})"
        ));
    }
    validate_greeks_domain(forward, strike, tte_years, rate)?;
    Ok(implied_volatility_black76(
        option_price,
        forward,
        strike,
        tte_years,
        right,
        rate,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn price_and_greeks_agree_near_expiry_at_one_second_left() {
        let t_1s = 1.0 / (365.0 * 86_400.0);
        for right in [OptionRight::Ce, OptionRight::Pe] {
            let p = black76_raw_price(25500.0, 25500.0, t_1s, 0.20, right, 0.065);
            let g = black76_greeks(25500.0, 25500.0, t_1s, 0.20, right, 0.065);
            assert!(
                (p - g.price).abs() < 1e-9,
                "price/greeks mismatch near expiry: raw={p} vs greeks.price={}",
                g.price
            );
            let iv = implied_volatility_black76(g.price, 25500.0, 25500.0, t_1s, right, 0.065)
                .expect("should invert near-expiry price");
            assert!((iv - 0.20).abs() < 1e-3, "expected ~0.20, got {iv}");
        }
    }

    #[test]
    fn checked_greeks_and_iv_distinguish_invalid_inputs_from_no_solution() {
        // Put-call parity: C - P = df * (F - K)
        let f = 25650.0;
        let k = 25500.0;
        let t = 7.0 / 365.0;
        let r = 0.065;
        let ce = black76_greeks_checked(f, k, t, 0.18, OptionRight::Ce, r).unwrap();
        let pe = black76_greeks_checked(f, k, t, 0.18, OptionRight::Pe, r).unwrap();
        let expected_diff = (-r * t).exp() * (f - k);
        assert!(((ce.price - pe.price) - expected_diff).abs() < 1e-4);

        // Invalid inputs return Err
        assert!(black76_greeks_checked(0.0, k, t, 0.18, OptionRight::Ce, r).is_err());
        assert!(black76_greeks_checked(f, k, -0.01, 0.18, OptionRight::Ce, r).is_err());
        assert!(black76_greeks_checked(f, k, t, f64::NAN, OptionRight::Ce, r).is_err());
        assert!(implied_volatility_black76_checked(f64::NAN, f, k, t, OptionRight::Ce, r).is_err());
        assert!(implied_volatility_black76_checked(-1.0, f, k, t, OptionRight::Ce, r).is_err());
        assert!(implied_volatility_black76_checked(10.0, f, k, 0.0, OptionRight::Ce, r).is_err());

        // Valid quote above upper bound returns Ok(None) (no solution, not invalid input)
        assert_eq!(
            implied_volatility_black76_checked(30000.0, f, k, t, OptionRight::Ce, r).unwrap(),
            None
        );
        // Valid quote below intrinsic returns Ok(None)
        assert_eq!(
            implied_volatility_black76_checked(10.0, 25650.0, 25500.0, t, OptionRight::Ce, r)
                .unwrap(),
            None
        );

        // Adversarial near-expiry ITM cases:
        // 1. Sub-intrinsic by 5e-7 (99.9999995 < 100.0) at 1s to expiry, rate=0 -> MUST be None!
        let t_1s = 1.0 / (365.0 * 86_400.0);
        assert_eq!(
            implied_volatility_black76_checked(99.9999995, 25600.0, 25500.0, t_1s, OptionRight::Ce, 0.0)
                .unwrap(),
            None
        );
        // 2. Exact intrinsic (100.0) has zero time value -> MUST be None!
        assert_eq!(
            implied_volatility_black76_checked(100.0, 25600.0, 25500.0, t_1s, OptionRight::Ce, 0.0)
                .unwrap(),
            None
        );
        // 3. Numerically flat deep-ITM 1s bracket (even slightly above intrinsic) -> MUST be None!
        assert_eq!(
            implied_volatility_black76_checked(100.0000001, 25600.0, 25500.0, t_1s, OptionRight::Ce, 0.0)
                .unwrap(),
            None
        );
    }
}
