//! Fixed-point integer price & money representation (`i64` scaled by 10,000 = 0.0001 INR).
//!
//! Eliminates IEEE-754 floating-point drift in order prices, tick rounding, fills,
//! and ledger P&L while preserving exact sub-paise precision for Indian statutory charges.

use serde::{Deserialize, Serialize};
use std::fmt;

/// Scale factor: 1.0000 INR == 10_000 units (1 paise == 100 units, 0.05 tick == 500 units).
pub const PRICE_SCALE: i64 = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
pub struct FixedPrice(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundDir {
    Nearest,
    Up,
    Down,
}

impl FixedPrice {
    pub const ZERO: FixedPrice = FixedPrice(0);

    #[inline]
    pub fn from_inr(inr: f64) -> Self {
        Self((inr * PRICE_SCALE as f64).round() as i64)
    }

    #[inline]
    pub fn to_inr(self) -> f64 {
        self.0 as f64 / PRICE_SCALE as f64
    }

    #[inline]
    pub fn is_positive(self) -> bool {
        self.0 > 0
    }

    /// Round to an exchange tick size cleanly in integer arithmetic (zero float error).
    pub fn round_to_tick(self, tick: FixedPrice, dir: RoundDir) -> Self {
        assert!(tick.0 > 0, "tick size must be positive");
        let t = tick.0;
        let q = match dir {
            RoundDir::Down => self.0.div_euclid(t),
            RoundDir::Up => (self.0 + t - 1).div_euclid(t),
            RoundDir::Nearest => (self.0 + t / 2).div_euclid(t),
        };
        FixedPrice(q.max(1) * t)
    }

    #[inline]
    pub fn scale_bps(self, bps: i64) -> Self {
        // price * (10_000 + bps) / 10_000 using i128 to avoid overflow
        let num = (self.0 as i128) * ((10_000i128) + (bps as i128));
        FixedPrice((num / 10_000i128) as i64)
    }

    #[inline]
    pub fn abs_diff_bps(self, reference: FixedPrice) -> f64 {
        if reference.0 == 0 {
            return f64::INFINITY;
        }
        ((self.0 - reference.0).abs() as f64 / reference.0 as f64) * 10_000.0
    }
}

impl fmt::Display for FixedPrice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:.4}", self.to_inr())
    }
}
