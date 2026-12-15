"""Thin Python client for the versioned JSONL `daytrader-cli engine-batch` RPC boundary.

Keeps all canonical financial formulas, 2026 Indian statutory/brokerage charges, SEBI
margins, Black-76 pricing/IV, VRP presets, and daily-bar VRP study economics inside Rust
(`daytrader-core`), invoking one bounded subprocess per batch with strict schema and ID
validation and `allow_nan=False` serialization.
"""
from __future__ import annotations

import json
import math
import os
import subprocess
from decimal import Decimal, ROUND_HALF_UP
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Union

PROTOCOL_VERSION = 1
PRICE_SCALE = 10_000
MAX_PRICE_INR = 1e11
MAX_BATCH_ITEMS = 10_000
MAX_LINE_BYTES = 16 * 1024 * 1024
MAX_BATCH_PAYLOAD_BYTES = 32 * 1024 * 1024


class EngineCliError(RuntimeError):
    """Base error for Rust `daytrader-cli engine-batch` invocations."""


class EngineCliNotFoundError(EngineCliError):
    """Raised when the `daytrader-cli` binary is missing or not executable."""


class EngineCliTimeoutError(EngineCliError):
    """Raised when a bounded `engine-batch` subprocess exceeds its timeout."""


class EngineCliProtocolError(EngineCliError):
    """Raised on non-zero exit, malformed JSONL, wrong protocol version, or ID mismatch."""


class EngineCliOperationError(EngineCliError):
    """Raised when Rust returns a structured `ok: false` error for a batch item."""

    def __init__(self, request_id: str, code: str, message: str) -> None:
        self.request_id = request_id
        self.code = code
        self.message = message
        super().__init__(f"engine-batch item '{request_id}' failed [{code}]: {message}")


def default_engine_cli_path() -> Path:
    env_override = os.environ.get("DAYTRADER_ENGINE_CLI", "").strip()
    if env_override:
        return Path(env_override)
    repo_root = Path(__file__).resolve().parents[2]
    return repo_root / "rust" / "target" / "release" / "daytrader-cli"


def resolve_engine_cli(engine_path: Optional[Union[Path, str]] = None) -> Path:
    path = (Path(engine_path) if engine_path is not None else default_engine_cli_path()).resolve()
    if not path.exists():
        raise EngineCliNotFoundError(
            f"daytrader-cli binary not found at '{path}'. "
            "Build it with: (cd rust && cargo build --release --workspace)"
        )
    if not path.is_file():
        raise EngineCliNotFoundError(f"daytrader-cli path is not a regular file: '{path}'")
    if not os.access(path, os.X_OK):
        raise EngineCliNotFoundError(f"daytrader-cli binary is not executable: '{path}'")
    return path


def _enum_str(value: Any) -> str:
    if isinstance(value, Enum):
        return str(value.value)
    if isinstance(value, str):
        return value
    raise ValueError(f"Expected string or Enum, got {type(value).__name__}")


def _require_finite_float(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number (got {value!r})")
    num = float(value)
    if not math.isfinite(num):
        raise ValueError(f"{name} must be finite (got {value!r})")
    return num


def _require_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer (got {value!r})")
    return value


def _require_bool(value: Any, name: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{name} must be a strict boolean (got {value!r})")
    return value


def _reject_nonfinite_json_constant(token: str) -> Any:
    raise ValueError(f"Non-finite JSON constant in engine-batch response: {token}")


def _parse_finite_json_float(token: str) -> float:
    val = float(token)
    if not math.isfinite(val):
        raise ValueError(f"Non-finite JSON float in engine-batch response: {token}")
    return val


def inr_to_scaled(price_inr: Any, *, name: str = "price", allow_zero: bool = True) -> int:
    """Convert an INR float into exact Rust `FixedPrice` integer units (₹0.0001)."""
    val = _require_finite_float(price_inr, name)
    if allow_zero:
        if val < 0.0 or val > MAX_PRICE_INR:
            raise ValueError(f"{name} must be in [0, {MAX_PRICE_INR}] (got {val})")
    else:
        if val <= 0.0 or val > MAX_PRICE_INR:
            raise ValueError(f"{name} must be in (0, {MAX_PRICE_INR}] (got {val})")
    return int((Decimal(str(val)) * PRICE_SCALE).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def run_engine_batch(
    requests: Sequence[Mapping[str, Any]],
    *,
    engine_path: Optional[Union[Path, str]] = None,
    timeout_sec: float = 30.0,
    allow_item_errors: bool = False,
) -> List[Dict[str, Any]]:
    """Execute a bounded sequence of version-1 requests in one `daytrader-cli engine-batch` call."""
    timeout = _require_finite_float(timeout_sec, "timeout_sec")
    if timeout <= 0.0:
        raise ValueError(f"timeout_sec must be > 0 (got {timeout_sec})")
    if not requests:
        return []
    if len(requests) > MAX_BATCH_ITEMS:
        raise ValueError(
            f"engine-batch request count {len(requests)} exceeds MAX_BATCH_ITEMS ({MAX_BATCH_ITEMS})"
        )

    cli = resolve_engine_cli(engine_path)
    expected_ids: List[str] = []
    seen_ids: set[str] = set()
    encoded_lines: List[str] = []
    total_payload_bytes = 0

    for idx, req in enumerate(requests):
        if not isinstance(req, Mapping):
            raise ValueError(f"Request #{idx} must be a mapping")
        req_id = req.get("id")
        if not isinstance(req_id, str) or not req_id:
            raise ValueError(f"Request #{idx} must have a non-empty string 'id'")
        if req_id in seen_ids:
            raise ValueError(f"Duplicate request id in batch: '{req_id}'")
        seen_ids.add(req_id)
        expected_ids.append(req_id)

        envelope = dict(req)
        if "version" not in envelope:
            envelope["version"] = PROTOCOL_VERSION
        encoded = json.dumps(envelope, separators=(",", ":"), allow_nan=False)
        line_bytes = len(encoded.encode("utf-8")) + 1
        if line_bytes > MAX_LINE_BYTES:
            raise ValueError(
                f"Request '{req_id}' serialized size {line_bytes} exceeds MAX_LINE_BYTES ({MAX_LINE_BYTES})"
            )
        total_payload_bytes += line_bytes
        if total_payload_bytes > MAX_BATCH_PAYLOAD_BYTES:
            raise ValueError(
                f"engine-batch payload size {total_payload_bytes} exceeds MAX_BATCH_PAYLOAD_BYTES ({MAX_BATCH_PAYLOAD_BYTES})"
            )
        encoded_lines.append(encoded)

    payload = "\n".join(encoded_lines) + "\n"
    try:
        proc = subprocess.run(
            [str(cli), "engine-batch"],
            input=payload,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise EngineCliTimeoutError(
            f"daytrader-cli engine-batch timed out after {timeout:.2f}s"
        ) from exc
    except OSError as exc:
        raise EngineCliNotFoundError(
            f"Failed to execute daytrader-cli at '{cli}': {exc}"
        ) from exc

    if proc.returncode != 0:
        stderr_snippet = (proc.stderr or "").strip()[:500]
        raise EngineCliProtocolError(
            f"daytrader-cli engine-batch exited with code {proc.returncode}: {stderr_snippet}"
        )

    # Split strictly on LF (`\n`), NOT `.splitlines()`, so valid echoed JSON strings
    # containing U+2028/U+2029 are never fractured into multiple lines.
    out_lines = [line.rstrip("\r") for line in proc.stdout.split("\n") if line.strip()]
    if len(out_lines) != len(expected_ids):
        raise EngineCliProtocolError(
            f"Response line count mismatch: expected {len(expected_ids)}, got {len(out_lines)}"
        )

    responses: List[Dict[str, Any]] = []
    for expected_id, raw_line in zip(expected_ids, out_lines):
        try:
            resp = json.loads(
                raw_line,
                parse_constant=_reject_nonfinite_json_constant,
                parse_float=_parse_finite_json_float,
            )
        except (json.JSONDecodeError, ValueError) as exc:
            raise EngineCliProtocolError(f"Malformed JSON from engine-batch: {exc}") from exc
        if not isinstance(resp, dict):
            raise EngineCliProtocolError("engine-batch response line is not a JSON object")
        resp_ver = resp.get("version")
        if type(resp_ver) is not int or resp_ver != PROTOCOL_VERSION:
            raise EngineCliProtocolError(
                f"Unexpected response version {resp_ver!r} (expected {PROTOCOL_VERSION})"
            )
        if resp.get("id") != expected_id:
            raise EngineCliProtocolError(
                f"Response ID mismatch: expected '{expected_id}', got {resp.get('id')!r}"
            )
        ok = resp.get("ok")
        if not isinstance(ok, bool):
            raise EngineCliProtocolError(f"Response '{expected_id}' missing boolean 'ok'")
        if ok:
            if not isinstance(resp.get("result"), dict):
                raise EngineCliProtocolError(f"Response '{expected_id}' missing dict 'result'")
        else:
            err = resp.get("error")
            if (
                not isinstance(err, dict)
                or not isinstance(err.get("code"), str)
                or not isinstance(err.get("message"), str)
            ):
                raise EngineCliProtocolError(
                    f"Error response '{expected_id}' missing valid 'error' object"
                )
            if not allow_item_errors:
                raise EngineCliOperationError(expected_id, err["code"], err["message"])
        responses.append(resp)

    return responses


def _extract_seg_exch(item: Mapping[str, Any]) -> tuple[str, str, Optional[int]]:
    inst = item.get("instrument")
    if inst is not None:
        seg = _enum_str(getattr(inst, "segment"))
        exch = _enum_str(getattr(inst, "exchange"))
        strike_attr = getattr(inst, "strike", None)
        strike_scaled = (
            inr_to_scaled(strike_attr, name="instrument.strike", allow_zero=False)
            if strike_attr is not None
            else None
        )
    else:
        seg = _enum_str(item["segment"])
        exch = _enum_str(item["exchange"])
        strike_scaled = None

    if "strike_scaled" in item and item["strike_scaled"] is not None:
        strike_scaled = _require_int(item["strike_scaled"], "strike_scaled")
    elif "strike" in item and item["strike"] is not None:
        strike_scaled = inr_to_scaled(item["strike"], name="strike", allow_zero=False)
    return seg, exch, strike_scaled


def _resolve_scaled_price(
    item: Mapping[str, Any],
    scaled_key: str,
    inr_keys: Sequence[str],
    *,
    allow_zero: bool = True,
    default: Optional[int] = None,
) -> int:
    if scaled_key in item and item[scaled_key] is not None:
        return _require_int(item[scaled_key], scaled_key)
    for k in inr_keys:
        if k in item and item[k] is not None:
            return inr_to_scaled(item[k], name=k, allow_zero=allow_zero)
    if default is not None:
        return default
    raise ValueError(f"Missing required price field ({scaled_key} or {inr_keys[0]})")


def calc_fees_batch(
    items: Sequence[Mapping[str, Any]],
    *,
    engine_path: Optional[Union[Path, str]] = None,
    timeout_sec: float = 30.0,
) -> List[Dict[str, float]]:
    """Compute exact 2026 Indian leg charges for a batch via Rust `engine-batch`."""
    reqs: List[Dict[str, Any]] = []
    for idx, item in enumerate(items):
        seg, exch, _ = _extract_seg_exch(item)
        price_scaled = _resolve_scaled_price(item, "price_scaled", ("price", "price_inr"))
        ex_scaled = _resolve_scaled_price(
            item,
            "exercised_intrinsic_scaled",
            ("exercised_intrinsic", "exercised_intrinsic_inr"),
            allow_zero=True,
            default=0,
        )
        reqs.append(
            {
                "version": PROTOCOL_VERSION,
                "id": f"fees-{idx}",
                "op": "fees",
                "args": {
                    "segment": seg,
                    "exchange": exch,
                    "side": _enum_str(item["side"]),
                    "qty": _require_int(item["qty"], "qty"),
                    "price_scaled": price_scaled,
                    "exercised_intrinsic_scaled": ex_scaled,
                    "fee_profile": _enum_str(item.get("fee_profile", "zerodha_20")),
                },
            }
        )
    return [r["result"] for r in run_engine_batch(reqs, engine_path=engine_path, timeout_sec=timeout_sec)]


def calc_incremental_fees_batch(
    items: Sequence[Mapping[str, Any]],
    *,
    engine_path: Optional[Union[Path, str]] = None,
    timeout_sec: float = 30.0,
) -> List[Dict[str, float]]:
    """Compute exact incremental partial-fill 2026 leg charges for a batch via Rust."""
    reqs: List[Dict[str, Any]] = []
    for idx, item in enumerate(items):
        seg, exch, _ = _extract_seg_exch(item)
        price_scaled = _resolve_scaled_price(item, "price_scaled", ("price", "price_inr"))
        ex_scaled = _resolve_scaled_price(
            item,
            "exercised_intrinsic_scaled",
            ("exercised_intrinsic", "exercised_intrinsic_inr"),
            allow_zero=True,
            default=0,
        )
        prior_to = _require_finite_float(
            item.get("prior_order_turnover_inr", item.get("prior_order_turnover", 0.0)),
            "prior_order_turnover_inr",
        )
        prior_brok = _require_finite_float(
            item.get("prior_order_brokerage_inr", item.get("prior_order_brokerage", 0.0)),
            "prior_order_brokerage_inr",
        )
        reqs.append(
            {
                "version": PROTOCOL_VERSION,
                "id": f"inc-fees-{idx}",
                "op": "incremental_fees",
                "args": {
                    "segment": seg,
                    "exchange": exch,
                    "side": _enum_str(item["side"]),
                    "qty": _require_int(item["qty"], "qty"),
                    "price_scaled": price_scaled,
                    "exercised_intrinsic_scaled": ex_scaled,
                    "fee_profile": _enum_str(item.get("fee_profile", "zerodha_20")),
                    "prior_order_turnover_inr": prior_to,
                    "prior_order_brokerage_inr": prior_brok,
                },
            }
        )
    return [r["result"] for r in run_engine_batch(reqs, engine_path=engine_path, timeout_sec=timeout_sec)]


def calc_indicative_margin_batch(
    items: Sequence[Mapping[str, Any]],
    *,
    engine_path: Optional[Union[Path, str]] = None,
    timeout_sec: float = 30.0,
) -> List[float]:
    """Compute conservative SEBI-compliant required margins (INR) for a batch via Rust."""
    reqs: List[Dict[str, Any]] = []
    for idx, item in enumerate(items):
        seg, exch, strike_scaled = _extract_seg_exch(item)
        price_scaled = _resolve_scaled_price(
            item, "price_scaled", ("price", "price_inr"), allow_zero=False
        )
        spot_scaled = _resolve_scaled_price(
            item, "spot_price_scaled", ("spot_price", "spot_price_inr"), allow_zero=True, default=0
        )
        args: Dict[str, Any] = {
            "segment": seg,
            "exchange": exch,
            "side": _enum_str(item["side"]),
            "qty": _require_int(item["qty"], "qty"),
            "price_scaled": price_scaled,
            "spot_price_scaled": spot_scaled,
            "equity_mis_leverage": _require_finite_float(
                item.get("equity_mis_leverage", 3.0), "equity_mis_leverage"
            ),
            "is_expiry_day": _require_bool(item.get("is_expiry_day", False), "is_expiry_day"),
            "has_protective_hedge": _require_bool(
                item.get("has_protective_hedge", False), "has_protective_hedge"
            ),
        }
        if strike_scaled is not None:
            args["strike_scaled"] = strike_scaled
        reqs.append(
            {
                "version": PROTOCOL_VERSION,
                "id": f"margin-{idx}",
                "op": "indicative_margin",
                "args": args,
            }
        )
    margins: List[float] = []
    for r in run_engine_batch(reqs, engine_path=engine_path, timeout_sec=timeout_sec):
        raw_m = r["result"].get("required_margin_inr")
        if isinstance(raw_m, bool) or not isinstance(raw_m, (int, float)) or not math.isfinite(float(raw_m)):
            raise EngineCliProtocolError(f"Non-finite required_margin_inr from engine-batch: {raw_m!r}")
        margins.append(float(raw_m))
    return margins


def calc_black76_batch(
    items: Sequence[Mapping[str, Any]],
    *,
    engine_path: Optional[Union[Path, str]] = None,
    timeout_sec: float = 30.0,
) -> List[Dict[str, float]]:
    """Compute Black-76 option prices & Greeks for a batch via Rust."""
    reqs: List[Dict[str, Any]] = []
    for idx, item in enumerate(items):
        tte = item.get("tte_years", item.get("time_to_expiry_years"))
        reqs.append(
            {
                "version": PROTOCOL_VERSION,
                "id": f"b76-{idx}",
                "op": "black76",
                "args": {
                    "forward": _require_finite_float(item["forward"], "forward"),
                    "strike": _require_finite_float(item["strike"], "strike"),
                    "tte_years": _require_finite_float(tte, "tte_years"),
                    "iv": _require_finite_float(item["iv"], "iv"),
                    "right": _enum_str(item["right"]),
                    "rate": _require_finite_float(item.get("rate", 0.065), "rate"),
                },
            }
        )
    return [r["result"] for r in run_engine_batch(reqs, engine_path=engine_path, timeout_sec=timeout_sec)]


def calc_iv_batch(
    items: Sequence[Mapping[str, Any]],
    *,
    engine_path: Optional[Union[Path, str]] = None,
    timeout_sec: float = 30.0,
) -> List[Optional[float]]:
    """Solve Black-76 implied volatility for a batch via Rust (`None` when quote has no solution)."""
    reqs: List[Dict[str, Any]] = []
    for idx, item in enumerate(items):
        tte = item.get("tte_years", item.get("time_to_expiry_years"))
        reqs.append(
            {
                "version": PROTOCOL_VERSION,
                "id": f"iv-{idx}",
                "op": "implied_volatility",
                "args": {
                    "option_price": _require_finite_float(item["option_price"], "option_price"),
                    "forward": _require_finite_float(item["forward"], "forward"),
                    "strike": _require_finite_float(item["strike"], "strike"),
                    "tte_years": _require_finite_float(tte, "tte_years"),
                    "right": _enum_str(item["right"]),
                    "rate": _require_finite_float(item.get("rate", 0.065), "rate"),
                },
            }
        )
    out: List[Optional[float]] = []
    for resp in run_engine_batch(reqs, engine_path=engine_path, timeout_sec=timeout_sec):
        res = resp["result"]
        status = res.get("status")
        if status == "solved":
            raw_iv = res.get("iv")
            if isinstance(raw_iv, bool) or not isinstance(raw_iv, (int, float)) or not math.isfinite(float(raw_iv)):
                raise EngineCliProtocolError(f"Non-finite solved IV from engine-batch: {raw_iv!r}")
            out.append(float(raw_iv))
        elif status == "no_solution":
            out.append(None)
        else:
            raise EngineCliProtocolError(f"Unexpected implied_volatility status: {status!r}")
    return out


def build_vrp_presets_batch(
    items: Sequence[Mapping[str, Any]],
    *,
    engine_path: Optional[Union[Path, str]] = None,
    timeout_sec: float = 30.0,
) -> List[Dict[str, Any]]:
    """Build canonical Rust `NiftyVrpConfig` dicts for `v1`, `v2`, `v3-smart`, or `v4-kotak-smart` presets."""
    reqs: List[Dict[str, Any]] = []
    for idx, item in enumerate(items):
        args: Dict[str, Any] = {
            "preset": str(item["preset"]),
            "blocked_by_macro_event": _require_bool(
                item.get("blocked_by_macro_event", False), "blocked_by_macro_event"
            ),
            "risk_multiplier": _require_finite_float(
                item.get("risk_multiplier", 1.0), "risk_multiplier"
            ),
        }
        for opt_float_key in ("prior_close_spot", "trailing_rv_pct", "india_vix_pct"):
            if item.get(opt_float_key) is not None:
                args[opt_float_key] = _require_finite_float(item[opt_float_key], opt_float_key)
        if item.get("macro_event_reason") is not None:
            args["macro_event_reason"] = str(item["macro_event_reason"])
        reqs.append(
            {
                "version": PROTOCOL_VERSION,
                "id": f"vrp-preset-{idx}",
                "op": "vrp_presets",
                "args": args,
            }
        )
    return [
        dict(r["result"]["config"])
        for r in run_engine_batch(reqs, engine_path=engine_path, timeout_sec=timeout_sec)
    ]


def eval_vrp_study_batch(
    items: Sequence[Mapping[str, Any]],
    *,
    engine_path: Optional[Union[Path, str]] = None,
    timeout_sec: float = 30.0,
) -> List[Dict[str, Any]]:
    """Evaluate daily-bar VRP Iron Condor sessions in a single Rust batch."""
    reqs: List[Dict[str, Any]] = []
    for idx, item in enumerate(items):
        reqs.append(
            {
                "version": PROTOCOL_VERSION,
                "id": f"vrp-study-{idx}",
                "op": "vrp_study_eval",
                "args": dict(item),
            }
        )
    return [r["result"] for r in run_engine_batch(reqs, engine_path=engine_path, timeout_sec=timeout_sec)]
