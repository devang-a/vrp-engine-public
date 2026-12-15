//! Jane Street-style Compile-Time Algebraic Order State Machine.
//!
//! Impossible state combinations (e.g. simultaneously filled & cancelled,
//! broker_order_id present on an unsubmitted order, or overfilling an order)
//! are unrepresentable in the type system and strictly guarded by exhaustive `match`.

use crate::instruments::{ProductType, Side};
use crate::money::FixedPrice;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IllegalOrderTransition(pub String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OrderType {
    Limit,
    SlLimit,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FillRecord {
    pub fill_id: String,
    pub ts_ns: i64,
    pub qty: i64,
    pub price: FixedPrice,
    pub fees: f64,
    pub slippage: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OrderState {
    Created {
        ts_ns: i64,
    },
    RiskRejected {
        ts_ns: i64,
        reason: String,
    },
    PendingSubmit {
        ts_ns: i64,
        approved_limit_price: FixedPrice,
    },
    Submitted {
        ts_ns: i64,
        broker_order_id: String,
        limit_price: FixedPrice,
    },
    PartiallyFilled {
        ts_ns: i64,
        broker_order_id: String,
        limit_price: FixedPrice,
        filled_qty: i64,
        avg_fill_price: FixedPrice,
        total_fees: f64,
        total_slippage: f64,
    },
    PendingCancel {
        ts_ns: i64,
        broker_order_id: String,
        filled_qty: i64,
        avg_fill_price: FixedPrice,
        total_fees: f64,
        total_slippage: f64,
    },
    Filled {
        ts_ns: i64,
        broker_order_id: String,
        filled_qty: i64,
        avg_fill_price: FixedPrice,
        total_fees: f64,
        total_slippage: f64,
    },
    Cancelled {
        ts_ns: i64,
        broker_order_id: String,
        filled_qty: i64,
        avg_fill_price: FixedPrice,
        total_fees: f64,
        total_slippage: f64,
        reason: String,
    },
    Rejected {
        ts_ns: i64,
        broker_order_id: Option<String>,
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Order {
    #[serde(default)]
    pub reduce_only: bool,
    pub client_order_id: String,
    pub strategy_id: String,
    pub book: String,
    pub instrument_id: String,
    pub side: Side,
    pub qty: i64,
    pub order_type: OrderType,
    pub limit_price: FixedPrice,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_price: Option<FixedPrice>,
    pub product: ProductType,
    pub state: OrderState,
    pub is_emergency_flatten: bool,
    pub basket_id: Option<String>,
    pub tag: String,
    pub fills: Vec<FillRecord>,
}

impl Order {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.state,
            OrderState::RiskRejected { .. }
                | OrderState::Filled { .. }
                | OrderState::Cancelled { .. }
                | OrderState::Rejected { .. }
        )
    }

    pub fn is_active(&self) -> bool {
        !self.is_terminal()
    }

    pub fn filled_qty(&self) -> i64 {
        match &self.state {
            OrderState::PartiallyFilled { filled_qty, .. }
            | OrderState::PendingCancel { filled_qty, .. }
            | OrderState::Filled { filled_qty, .. }
            | OrderState::Cancelled { filled_qty, .. } => *filled_qty,
            _ => 0,
        }
    }

    pub fn remaining_qty(&self) -> i64 {
        self.qty - self.filled_qty()
    }

    pub fn avg_fill_price(&self) -> FixedPrice {
        match &self.state {
            OrderState::PartiallyFilled { avg_fill_price, .. }
            | OrderState::PendingCancel { avg_fill_price, .. }
            | OrderState::Filled { avg_fill_price, .. }
            | OrderState::Cancelled { avg_fill_price, .. } => *avg_fill_price,
            _ => FixedPrice::ZERO,
        }
    }

    pub fn broker_order_id(&self) -> Option<&str> {
        match &self.state {
            OrderState::Submitted {
                broker_order_id, ..
            }
            | OrderState::PartiallyFilled {
                broker_order_id, ..
            }
            | OrderState::PendingCancel {
                broker_order_id, ..
            }
            | OrderState::Filled {
                broker_order_id, ..
            }
            | OrderState::Cancelled {
                broker_order_id, ..
            } => Some(broker_order_id.as_str()),
            OrderState::Rejected {
                broker_order_id, ..
            } => broker_order_id.as_deref(),
            _ => None,
        }
    }

    pub fn on_risk_approved(
        &self,
        ts_ns: i64,
        approved_limit_price: FixedPrice,
    ) -> Result<Order, IllegalOrderTransition> {
        match self.state {
            OrderState::Created { .. } => {
                let mut next = self.clone();
                next.limit_price = approved_limit_price;
                next.state = OrderState::PendingSubmit {
                    ts_ns,
                    approved_limit_price,
                };
                Ok(next)
            }
            _ => Err(IllegalOrderTransition(format!(
                "cannot approve {} from {:?}",
                self.client_order_id, self.state
            ))),
        }
    }

    pub fn on_risk_rejected(
        &self,
        ts_ns: i64,
        reason: String,
    ) -> Result<Order, IllegalOrderTransition> {
        match self.state {
            OrderState::Created { .. } => {
                let mut next = self.clone();
                next.state = OrderState::RiskRejected { ts_ns, reason };
                Ok(next)
            }
            _ => Err(IllegalOrderTransition(format!(
                "cannot risk-reject {} from {:?}",
                self.client_order_id, self.state
            ))),
        }
    }

    pub fn on_broker_ack(
        &self,
        ts_ns: i64,
        broker_order_id: String,
    ) -> Result<Order, IllegalOrderTransition> {
        match self.state {
            OrderState::PendingSubmit {
                approved_limit_price,
                ..
            } => {
                let mut next = self.clone();
                next.state = OrderState::Submitted {
                    ts_ns,
                    broker_order_id,
                    limit_price: approved_limit_price,
                };
                Ok(next)
            }
            _ => Err(IllegalOrderTransition(format!(
                "cannot broker-ack {} from {:?}",
                self.client_order_id, self.state
            ))),
        }
    }

    pub fn on_fill(
        &self,
        ts_ns: i64,
        fill_id: String,
        fill_qty: i64,
        fill_price: FixedPrice,
        fees: f64,
        slippage: f64,
    ) -> Result<Order, IllegalOrderTransition> {
        if fill_qty <= 0 {
            return Err(IllegalOrderTransition(format!(
                "fill_qty must be positive, got {fill_qty}"
            )));
        }
        let (broker_id, prev_qty, prev_avg, prev_fees, prev_slip) = match &self.state {
            OrderState::Submitted {
                broker_order_id, ..
            } => (broker_order_id.clone(), 0i64, FixedPrice::ZERO, 0.0, 0.0),
            OrderState::PartiallyFilled {
                broker_order_id,
                filled_qty,
                avg_fill_price,
                total_fees,
                total_slippage,
                ..
            }
            | OrderState::PendingCancel {
                broker_order_id,
                filled_qty,
                avg_fill_price,
                total_fees,
                total_slippage,
                ..
            } => (
                broker_order_id.clone(),
                *filled_qty,
                *avg_fill_price,
                *total_fees,
                *total_slippage,
            ),
            _ => {
                return Err(IllegalOrderTransition(format!(
                    "cannot fill {} from {:?}",
                    self.client_order_id, self.state
                )))
            }
        };

        let new_qty = prev_qty + fill_qty;
        if new_qty > self.qty {
            return Err(IllegalOrderTransition(format!(
                "overfill on {}: {prev_qty} + {fill_qty} > {}",
                self.client_order_id, self.qty
            )));
        }
        let avg_num =
            (prev_qty as i128) * (prev_avg.0 as i128) + (fill_qty as i128) * (fill_price.0 as i128);
        let new_avg = FixedPrice((avg_num / (new_qty as i128)) as i64);
        let new_fees = ((prev_fees + fees) * 10_000.0).round() / 10_000.0;
        let new_slip = ((prev_slip + slippage) * 10_000.0).round() / 10_000.0;

        let mut next = self.clone();
        next.fills.push(FillRecord {
            fill_id,
            ts_ns,
            qty: fill_qty,
            price: fill_price,
            fees,
            slippage,
        });
        next.state = if new_qty == self.qty {
            OrderState::Filled {
                ts_ns,
                broker_order_id: broker_id,
                filled_qty: new_qty,
                avg_fill_price: new_avg,
                total_fees: new_fees,
                total_slippage: new_slip,
            }
        } else {
            OrderState::PartiallyFilled {
                ts_ns,
                broker_order_id: broker_id,
                limit_price: self.limit_price,
                filled_qty: new_qty,
                avg_fill_price: new_avg,
                total_fees: new_fees,
                total_slippage: new_slip,
            }
        };
        Ok(next)
    }

    pub fn on_cancel_requested(&self, ts_ns: i64) -> Result<Order, IllegalOrderTransition> {
        let (broker_id, fq, avg, tf, ts) = match &self.state {
            OrderState::Submitted {
                broker_order_id, ..
            } => (broker_order_id.clone(), 0, FixedPrice::ZERO, 0.0, 0.0),
            OrderState::PartiallyFilled {
                broker_order_id,
                filled_qty,
                avg_fill_price,
                total_fees,
                total_slippage,
                ..
            } => (
                broker_order_id.clone(),
                *filled_qty,
                *avg_fill_price,
                *total_fees,
                *total_slippage,
            ),
            _ => {
                return Err(IllegalOrderTransition(format!(
                    "cannot cancel {} from {:?}",
                    self.client_order_id, self.state
                )))
            }
        };
        let mut next = self.clone();
        next.state = OrderState::PendingCancel {
            ts_ns,
            broker_order_id: broker_id,
            filled_qty: fq,
            avg_fill_price: avg,
            total_fees: tf,
            total_slippage: ts,
        };
        Ok(next)
    }

    pub fn on_cancelled(
        &self,
        ts_ns: i64,
        reason: String,
    ) -> Result<Order, IllegalOrderTransition> {
        let (broker_id, fq, avg, tf, ts) = match &self.state {
            OrderState::Submitted {
                broker_order_id, ..
            } => (broker_order_id.clone(), 0, FixedPrice::ZERO, 0.0, 0.0),
            OrderState::PartiallyFilled {
                broker_order_id,
                filled_qty,
                avg_fill_price,
                total_fees,
                total_slippage,
                ..
            }
            | OrderState::PendingCancel {
                broker_order_id,
                filled_qty,
                avg_fill_price,
                total_fees,
                total_slippage,
                ..
            } => (
                broker_order_id.clone(),
                *filled_qty,
                *avg_fill_price,
                *total_fees,
                *total_slippage,
            ),
            _ => {
                return Err(IllegalOrderTransition(format!(
                    "cannot complete cancel on {} from {:?}",
                    self.client_order_id, self.state
                )))
            }
        };
        let mut next = self.clone();
        next.state = OrderState::Cancelled {
            ts_ns,
            broker_order_id: broker_id,
            filled_qty: fq,
            avg_fill_price: avg,
            total_fees: tf,
            total_slippage: ts,
            reason,
        };
        Ok(next)
    }
}
