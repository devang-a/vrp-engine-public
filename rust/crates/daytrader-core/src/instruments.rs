//! Canonical instrument models for NSE Equity MIS and Index F&O (NFO/BFO).

use crate::money::{FixedPrice, RoundDir};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Segment {
    EquityMis,
    IndexFuture,
    IndexOption,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Exchange {
    Nse,
    Nfo,
    Bse,
    Bfo,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum OptionRight {
    Ce,
    Pe,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ProductType {
    Mis,
    Nrml,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Instrument {
    pub canonical_id: String,
    pub exchange: Exchange,
    pub segment: Segment,
    pub symbol: String,
    pub tick_size: FixedPrice,
    pub lot_size: i64,
    pub freeze_quantity: i64, // 0 == no exchange freeze limit
    pub isin: Option<String>,
    pub underlying: Option<String>,
    pub expiry: Option<String>, // YYYY-MM-DD
    pub strike: Option<FixedPrice>,
    pub right: Option<OptionRight>,
    pub is_weekly: bool,
    pub is_asm_esm: bool,
    pub lower_circuit: Option<FixedPrice>,
    pub upper_circuit: Option<FixedPrice>,
    pub upstox_key: Option<String>,
    pub zerodha_symbol: Option<String>,
}

impl Instrument {
    pub fn equity_mis(symbol: &str, isin: &str, is_asm_esm: bool) -> Self {
        let sym = symbol.trim().to_uppercase();
        Self {
            canonical_id: format!("NSE:EQ:{sym}"),
            exchange: Exchange::Nse,
            segment: Segment::EquityMis,
            symbol: sym.clone(),
            tick_size: FixedPrice::from_inr(0.05),
            lot_size: 1,
            freeze_quantity: 0,
            isin: Some(isin.to_string()),
            underlying: Some(sym.clone()),
            expiry: None,
            strike: None,
            right: None,
            is_weekly: false,
            is_asm_esm,
            lower_circuit: None,
            upper_circuit: None,
            upstox_key: Some(format!("NSE_EQ|{isin}")),
            zerodha_symbol: Some(format!("NSE:{sym}")),
        }
    }

    pub fn index_future(
        underlying: &str,
        expiry: &str,
        lot_size: i64,
        freeze_quantity: i64,
        exchange: Exchange,
    ) -> Self {
        let und = underlying.trim().to_uppercase();
        let exch_str = match exchange {
            Exchange::Nfo => "NFO",
            Exchange::Bfo => "BFO",
            Exchange::Nse => "NSE",
            Exchange::Bse => "BSE",
        };
        Self {
            canonical_id: format!("{exch_str}:FUT:{und}:{expiry}"),
            exchange,
            segment: Segment::IndexFuture,
            symbol: format!("{und}_{expiry}_FUT"),
            tick_size: FixedPrice::from_inr(0.05),
            lot_size,
            freeze_quantity,
            isin: None,
            underlying: Some(und),
            expiry: Some(expiry.to_string()),
            strike: None,
            right: None,
            is_weekly: false,
            is_asm_esm: false,
            lower_circuit: None,
            upper_circuit: None,
            upstox_key: None,
            zerodha_symbol: None,
        }
    }

    pub fn index_option(
        underlying: &str,
        expiry: &str,
        strike_inr: f64,
        right: OptionRight,
        lot_size: i64,
        freeze_quantity: i64,
        exchange: Exchange,
    ) -> Self {
        let und = underlying.trim().to_uppercase();
        let exch_str = match exchange {
            Exchange::Nfo => "NFO",
            Exchange::Bfo => "BFO",
            Exchange::Nse => "NSE",
            Exchange::Bse => "BSE",
        };
        let r_str = match right {
            OptionRight::Ce => "CE",
            OptionRight::Pe => "PE",
        };
        let k_str = if (strike_inr.fract()).abs() < 1e-9 {
            format!("{}", strike_inr as i64)
        } else {
            format!("{strike_inr:.2}")
        };
        Self {
            canonical_id: format!("{exch_str}:OPT:{und}:{expiry}:{k_str}:{r_str}"),
            exchange,
            segment: Segment::IndexOption,
            symbol: format!("{und}_{expiry}_{k_str}_{r_str}"),
            tick_size: FixedPrice::from_inr(0.05),
            lot_size,
            freeze_quantity,
            isin: None,
            underlying: Some(und),
            expiry: Some(expiry.to_string()),
            strike: Some(FixedPrice::from_inr(strike_inr)),
            right: Some(right),
            is_weekly: true,
            is_asm_esm: false,
            lower_circuit: None,
            upper_circuit: None,
            upstox_key: None,
            zerodha_symbol: None,
        }
    }

    #[inline]
    pub fn book_name(&self) -> &'static str {
        match self.segment {
            Segment::EquityMis => "equity_mis",
            Segment::IndexFuture | Segment::IndexOption => "index_fno",
        }
    }

    #[inline]
    pub fn default_product(&self) -> ProductType {
        match self.segment {
            Segment::EquityMis => ProductType::Mis,
            Segment::IndexFuture | Segment::IndexOption => ProductType::Nrml,
        }
    }

    #[inline]
    pub fn round_to_tick(&self, price: FixedPrice, dir: RoundDir) -> FixedPrice {
        price.round_to_tick(self.tick_size, dir)
    }

    pub fn validate_quantity(&self, qty: i64) -> Result<(), String> {
        if qty <= 0 {
            return Err(format!("quantity must be positive, got {qty}"));
        }
        if qty % self.lot_size != 0 {
            return Err(format!(
                "quantity {qty} for {} is not a multiple of lot_size {}",
                self.canonical_id, self.lot_size
            ));
        }
        Ok(())
    }

    /// Split large F&O quantities into legal exchange freeze-quantity slices.
    pub fn slice_for_freeze(&self, qty: i64) -> Result<Vec<i64>, String> {
        self.validate_quantity(qty)?;
        if self.freeze_quantity <= 0 || qty <= self.freeze_quantity {
            return Ok(vec![qty]);
        }
        let max_leg = (self.freeze_quantity / self.lot_size) * self.lot_size;
        if max_leg <= 0 {
            return Err(format!(
                "invalid freeze_quantity {} < lot_size {}",
                self.freeze_quantity, self.lot_size
            ));
        }
        let mut out = Vec::new();
        let mut rem = qty;
        while rem > 0 {
            let chunk = rem.min(max_leg);
            out.push(chunk);
            rem -= chunk;
        }
        Ok(out)
    }
}

#[derive(Debug, Default)]
pub struct InstrumentRegistry {
    by_id: HashMap<String, Instrument>,
    by_upstox: HashMap<String, String>,
}

impl InstrumentRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, inst: Instrument) {
        if let Some(ref uk) = inst.upstox_key {
            self.by_upstox.insert(uk.clone(), inst.canonical_id.clone());
        }
        self.by_id.insert(inst.canonical_id.clone(), inst);
    }

    pub fn get(&self, id: &str) -> Option<&Instrument> {
        self.by_id.get(id)
    }

    pub fn from_upstox_key(&self, key: &str) -> Option<&Instrument> {
        self.by_upstox.get(key).and_then(|id| self.by_id.get(id))
    }

    pub fn all_instruments(&self) -> impl Iterator<Item = &Instrument> {
        self.by_id.values()
    }
}
