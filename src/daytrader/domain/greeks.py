"""Thin typed Python facade for Black-76 option pricing, Greeks, and implied volatility.

All canonical Black-76 pricing and bisection IV formulas live in Rust
(`daytrader-core::greeks`) and are invoked via `daytrader.engine_cli` (`daytrader-cli engine-batch`).
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Union

from daytrader.domain.instruments import OptionRight
from daytrader.engine_cli import calc_black76_batch, calc_iv_batch


@dataclass(frozen=True)
class Greeks:
    price: float
    iv: float
    delta: float
    gamma: float
    theta_per_day: float
    vega_per_1pct: float


def black76_greeks(
    forward: float,
    strike: float,
    time_to_expiry_years: float,
    iv: float,
    right: OptionRight,
    rate: float = 0.065,
    engine_path: Optional[Union[Path, str]] = None,
) -> Greeks:
    """Compute European option price and Greeks under Black-76 via Rust."""
    res = calc_black76_batch(
        [
            {
                "forward": forward,
                "strike": strike,
                "tte_years": time_to_expiry_years,
                "iv": iv,
                "right": right,
                "rate": rate,
            }
        ],
        engine_path=engine_path,
    )[0]
    return Greeks(
        price=float(res["price"]),
        iv=float(res["iv"]),
        delta=float(res["delta"]),
        gamma=float(res["gamma"]),
        theta_per_day=float(res["theta_per_day"]),
        vega_per_1pct=float(res["vega_per_1pct"]),
    )


def implied_volatility_black76(
    option_price: float,
    forward: float,
    strike: float,
    time_to_expiry_years: float,
    right: OptionRight,
    rate: float = 0.065,
    tol: float = 1e-5,
    max_iter: int = 60,
    engine_path: Optional[Union[Path, str]] = None,
) -> Optional[float]:
    """Solve Black-76 implied volatility via Rust (returns None when valid quote has no root)."""
    # `tol` and `max_iter` are kept for call-signature compatibility; canonical tolerances live in Rust.
    _ = (tol, max_iter)
    return calc_iv_batch(
        [
            {
                "option_price": option_price,
                "forward": forward,
                "strike": strike,
                "tte_years": time_to_expiry_years,
                "right": right,
                "rate": rate,
            }
        ],
        engine_path=engine_path,
    )[0]
