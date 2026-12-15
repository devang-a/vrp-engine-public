"""Thin typed Python facade for 2026 Indian Intraday (Equity MIS) and Index F&O costs & margins.

All canonical statutory/brokerage charge and SEBI margin formulas live in Rust
(`daytrader-core::costs`) and are invoked via `daytrader.engine_cli` (`daytrader-cli engine-batch`).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal, ROUND_HALF_UP
from enum import Enum
import json
from pathlib import Path
from typing import Mapping, Optional, Union

from daytrader.domain.instruments import Instrument
from daytrader.engine_cli import (
    calc_fees_batch,
    calc_incremental_fees_batch,
    calc_indicative_margin_batch,
)


class Side(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


class FeeProfile(str, Enum):
    ZERODHA_20 = "zerodha_20"
    KOTAK_API_ZERO = "kotak_api_zero"
    SHOONYA_5 = "shoonya_5"


VALID_FEE_PROFILES = tuple(p.value for p in FeeProfile)


def validate_fee_profile(value: object, *, field_name: str = "fee_profile") -> str:
    """Strictly validate a fee profile string or FeeProfile enum (fail-closed on null/empty/bool/int)."""
    if isinstance(value, FeeProfile):
        return value.value
    if not isinstance(value, str) or value not in VALID_FEE_PROFILES:
        raise ValueError(
            f"Unsupported {field_name}: {value!r} (expected one of {', '.join(VALID_FEE_PROFILES)})"
        )
    return value


def resolve_policy_fee_profile(
    policy: Mapping[str, object],
    override: object = None,
    *,
    absent_default: str = FeeProfile.ZERODHA_20.value,
) -> str:
    """Resolve fee profile matching Rust `Policy` serde semantics:
    - if `planned_fee_profile` is present in `policy`, it MUST be a valid profile string (even when `override` is supplied);
    - missing `planned_fee_profile` key defaults to `zerodha_20`;
    - explicit `override` (when not None) must be valid and takes precedence after policy validation.
    """
    if "planned_fee_profile" in policy:
        policy_profile = validate_fee_profile(
            policy["planned_fee_profile"], field_name="planned_fee_profile"
        )
    else:
        policy_profile = validate_fee_profile(absent_default, field_name="absent_default")
    if override is not None:
        return validate_fee_profile(override, field_name="fee_profile")
    return policy_profile


def default_policy_fee_profile(policy_path: Optional[Path] = None) -> str:
    """Load `planned_fee_profile` from `config/policy.json` (fail-closed if present and invalid)."""
    if policy_path is not None:
        path = Path(policy_path)
        if not path.exists():
            raise FileNotFoundError(f"Policy file not found: {path}")
    else:
        path = Path(__file__).resolve().parents[3] / "config" / "policy.json"
        if not path.exists():
            return FeeProfile.ZERODHA_20.value
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, Mapping):
        raise ValueError(f"Policy file {path} must contain a JSON object")
    return resolve_policy_fee_profile(raw)


@dataclass(frozen=True)
class FeeBreakdown:
    turnover: float
    brokerage: float
    stt: float
    exchange_txn: float
    sebi_fee: float
    stamp_duty: float
    gst: float
    _total_override: Optional[float] = field(default=None, repr=False, compare=False)

    @property
    def total(self) -> float:
        if self._total_override is not None:
            return self._total_override
        total_sum = (
            self.brokerage
            + self.stt
            + self.exchange_txn
            + self.sebi_fee
            + self.stamp_duty
            + self.gst
        )
        return float(
            Decimal(str(total_sum)).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
        )


def _fee_breakdown_from_result(res: Mapping[str, float]) -> FeeBreakdown:
    return FeeBreakdown(
        turnover=float(res["turnover"]),
        brokerage=float(res["brokerage"]),
        stt=float(res["stt"]),
        exchange_txn=float(res["exchange_txn"]),
        sebi_fee=float(res["sebi_fee"]),
        stamp_duty=float(res["stamp_duty"]),
        gst=float(res["gst"]),
        _total_override=float(res["total"]) if "total" in res else None,
    )


def compute_leg_charges(
    instrument: Instrument,
    side: Side,
    qty: int,
    price: float,
    exercised_intrinsic: float = 0.0,
    fee_profile: Union[FeeProfile, str] = FeeProfile.ZERODHA_20,
    engine_path: Optional[Union[Path, str]] = None,
) -> FeeBreakdown:
    """Compute exact statutory + broker-profile brokerage charges for one executed fill leg via Rust."""
    res = calc_fees_batch(
        [
            {
                "instrument": instrument,
                "side": side,
                "qty": qty,
                "price": price,
                "exercised_intrinsic": exercised_intrinsic,
                "fee_profile": fee_profile,
            }
        ],
        engine_path=engine_path,
    )[0]
    return _fee_breakdown_from_result(res)


def compute_incremental_leg_charges(
    instrument: Instrument,
    side: Side,
    qty: int,
    price: float,
    exercised_intrinsic: float = 0.0,
    fee_profile: Union[FeeProfile, str] = FeeProfile.ZERODHA_20,
    prior_order_turnover: float = 0.0,
    prior_order_brokerage: float = 0.0,
    engine_path: Optional[Union[Path, str]] = None,
) -> FeeBreakdown:
    """Compute exact charges for one (possibly partial) fill of an order via Rust."""
    res = calc_incremental_fees_batch(
        [
            {
                "instrument": instrument,
                "side": side,
                "qty": qty,
                "price": price,
                "exercised_intrinsic": exercised_intrinsic,
                "fee_profile": fee_profile,
                "prior_order_turnover_inr": prior_order_turnover,
                "prior_order_brokerage_inr": prior_order_brokerage,
            }
        ],
        engine_path=engine_path,
    )[0]
    return _fee_breakdown_from_result(res)


def estimate_required_margin(
    instrument: Instrument,
    side: Side,
    qty: int,
    price: float,
    spot_price: float = 0.0,
    equity_mis_leverage: float = 3.0,
    is_expiry_day: bool = False,
    has_protective_hedge: bool = False,
    engine_path: Optional[Union[Path, str]] = None,
) -> float:
    """Conservative Indian margin estimator enforcing SEBI upfront & ELM rules via Rust."""
    return calc_indicative_margin_batch(
        [
            {
                "instrument": instrument,
                "side": side,
                "qty": qty,
                "price": price,
                "spot_price": spot_price,
                "equity_mis_leverage": equity_mis_leverage,
                "is_expiry_day": is_expiry_day,
                "has_protective_hedge": has_protective_hedge,
            }
        ],
        engine_path=engine_path,
    )[0]
