"""Deterministic offline Pre-Market Macro & Event Regime Gate for `ai-daytrader`.

Runs pre-open (e.g. 08:35 IST) or offline during `post-session-audit` to flag scheduled
high-impact macro shock days (Union Budget, RBI MPC policy decisions, US FOMC decisions,
major event shocks) and extreme overnight volatility/gap regimes.

Monotonic Safety Invariant:
  - `risk_multiplier` is strictly clamped to `[0.0, 1.0]`.
  - This gate can ONLY tighten risk or set `vrp_short_vol_allowed = False`.
  - It NEVER loosens `config/policy.json`, NEVER submits live orders, and NEVER runs
    on the `09:15-15:30 IST` execution hot path.
"""
from __future__ import annotations

import json
import math
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from daytrader.core.clock import IST
from daytrader.data.backfill import atomic_json

# Curated high-impact macro/policy dates (India Union Budget, RBI MPC, US FOMC spillover).
# Sources:
#   - RBI MPC FY 2025-26 / FY 2026-27 official policy resolution dates (rbi.org.in)
#   - US Federal Reserve official 2026-2027 FOMC calendar (federalreserve.gov); listed on the
#     IST trading day immediately following each 14:00 ET FOMC rate decision (NSE open spillover)
#   - India Union Budget (Feb 1)
# Users may extend (e.g. FY 2027-28 RBI MPC once published) via `config/macro_events_calendar.json`
# without touching `config/policy.json`.
BUILTIN_HIGH_IMPACT_EVENTS: Dict[str, List[Dict[str, str]]] = {
    # 2026
    "2026-01-29": [{"tag": "US_FOMC_SPILLOVER", "impact": "high", "source": "builtin_calendar"}],
    "2026-02-01": [{"tag": "INDIA_UNION_BUDGET", "impact": "high", "source": "builtin_calendar"}],
    "2026-02-06": [{"tag": "RBI_MPC_DECISION", "impact": "high", "source": "builtin_calendar"}],
    "2026-03-19": [{"tag": "US_FOMC_SPILLOVER", "impact": "high", "source": "builtin_calendar"}],
    "2026-04-08": [{"tag": "RBI_MPC_DECISION", "impact": "high", "source": "builtin_calendar"}],
    "2026-04-30": [{"tag": "US_FOMC_SPILLOVER", "impact": "high", "source": "builtin_calendar"}],
    "2026-06-05": [{"tag": "RBI_MPC_DECISION", "impact": "high", "source": "builtin_calendar"}],
    "2026-06-18": [{"tag": "US_FOMC_SPILLOVER", "impact": "high", "source": "builtin_calendar"}],
    "2026-07-30": [{"tag": "US_FOMC_SPILLOVER", "impact": "high", "source": "builtin_calendar"}],
    "2026-08-05": [{"tag": "RBI_MPC_DECISION", "impact": "high", "source": "builtin_calendar"}],
    "2026-09-17": [{"tag": "US_FOMC_SPILLOVER", "impact": "high", "source": "builtin_calendar"}],
    "2026-10-07": [{"tag": "RBI_MPC_DECISION", "impact": "high", "source": "builtin_calendar"}],
    "2026-10-29": [{"tag": "US_FOMC_SPILLOVER", "impact": "high", "source": "builtin_calendar"}],
    "2026-12-04": [{"tag": "RBI_MPC_DECISION", "impact": "high", "source": "builtin_calendar"}],
    "2026-12-10": [{"tag": "US_FOMC_SPILLOVER", "impact": "high", "source": "builtin_calendar"}],
    # 2027 (official FOMC rate-decision spillovers, Union Budget, and published Feb RBI MPC)
    "2027-01-28": [{"tag": "US_FOMC_SPILLOVER", "impact": "high", "source": "builtin_calendar"}],
    "2027-02-01": [{"tag": "INDIA_UNION_BUDGET", "impact": "high", "source": "builtin_calendar"}],
    "2027-02-05": [{"tag": "RBI_MPC_DECISION", "impact": "high", "source": "builtin_calendar"}],
    "2027-03-18": [{"tag": "US_FOMC_SPILLOVER", "impact": "high", "source": "builtin_calendar"}],
    "2027-04-29": [{"tag": "US_FOMC_SPILLOVER", "impact": "high", "source": "builtin_calendar"}],
    "2027-06-10": [{"tag": "US_FOMC_SPILLOVER", "impact": "high", "source": "builtin_calendar"}],
    "2027-07-29": [{"tag": "US_FOMC_SPILLOVER", "impact": "high", "source": "builtin_calendar"}],
    "2027-09-16": [{"tag": "US_FOMC_SPILLOVER", "impact": "high", "source": "builtin_calendar"}],
    "2027-11-18": [{"tag": "US_FOMC_SPILLOVER", "impact": "high", "source": "builtin_calendar"}],
}

MAX_OVERNIGHT_SCAN_CALENDAR_DAYS = 14

VALID_REGIMES = frozenset({"NORMAL", "CAUTION_HALF_RISK", "EVENT_RISK_BLOCKED"})
VALID_IMPACTS = frozenset({"low", "medium", "high"})


def _is_valid_iso_date(text: str) -> bool:
    if not isinstance(text, str) or len(text) != 10 or text[4] != "-" or text[7] != "-":
        return False
    try:
        datetime.strptime(text, "%Y-%m-%d")
        return True
    except ValueError:
        return False


def _resolve_overnight_scan_dates(
    trade_date: str,
    overnight_target_date: Optional[str] = None,
) -> List[str]:
    """Return calendar dates strictly after `trade_date` covered by an overnight carry window.

    - When `overnight_target_date` (e.g. `0-DTE` expiry date) is provided, scans `(trade_date, target]`.
    - Otherwise scans through the next weekday session (Mon-Thu -> `[+1]`; Fri -> `[Sat, Sun, Mon]`;
      Sat -> `[Sun, Mon]`; Sun -> `[Mon]`) so weekend Budgets and Monday macro decisions are never missed.
    """
    start = datetime.strptime(trade_date, "%Y-%m-%d").date()
    if overnight_target_date is not None:
        if not _is_valid_iso_date(overnight_target_date):
            raise ValueError(
                f"Invalid ISO overnight_target_date for pre-market regime: {overnight_target_date!r}"
            )
        target = datetime.strptime(overnight_target_date, "%Y-%m-%d").date()
        delta_days = (target - start).days
        if delta_days <= 0:
            raise ValueError(
                f"overnight_target_date ({overnight_target_date}) must be strictly after trade_date ({trade_date})"
            )
        if delta_days > MAX_OVERNIGHT_SCAN_CALENDAR_DAYS:
            raise ValueError(
                f"overnight_target_date ({overnight_target_date}) exceeds {MAX_OVERNIGHT_SCAN_CALENDAR_DAYS}-day scan window from {trade_date}"
            )
        return [(start + timedelta(days=offset)).isoformat() for offset in range(1, delta_days + 1)]

    wd = start.weekday()  # Mon=0 .. Sun=6
    if wd == 4:  # Friday -> scan Sat, Sun, Mon
        span = 3
    elif wd == 5:  # Saturday -> scan Sun, Mon
        span = 2
    else:  # Mon-Thu or Sunday -> scan next calendar day
        span = 1
    return [(start + timedelta(days=offset)).isoformat() for offset in range(1, span + 1)]


def _normalize_impact(raw_impact: Any) -> str:
    """Normalize event impact fail-closed: unknown/malformed impacts escalate to 'high'."""
    if not isinstance(raw_impact, str):
        return "high"
    norm = raw_impact.strip().lower()
    return norm if norm in VALID_IMPACTS else "high"


def _clamp_multiplier(val: Any) -> float:
    """Strictly clamp risk multiplier to [0.0, 1.0], failing closed (0.0) on NaN/Inf/invalid values."""
    if val is None or isinstance(val, bool):
        return 0.0
    try:
        parsed = float(val)
    except (TypeError, ValueError, OverflowError):
        return 0.0
    if not math.isfinite(parsed):
        return 0.0
    return round(max(0.0, min(1.0, parsed)), 4)


def _classify_regime(risk_multiplier: float, vrp_short_vol_allowed: bool) -> str:
    if not vrp_short_vol_allowed or risk_multiplier <= 0.0:
        return "EVENT_RISK_BLOCKED"
    if risk_multiplier < 1.0:
        return "CAUTION_HALF_RISK"
    return "NORMAL"


def _merge_reasons(
    first: Sequence[Dict[str, str]],
    second: Sequence[Dict[str, str]],
) -> List[Dict[str, str]]:
    out: List[Dict[str, str]] = []
    seen = set()
    for item in list(first) + list(second):
        key = (item.get("tag", ""), item.get("impact", ""), item.get("source", ""))
        if key not in seen:
            seen.add(key)
            out.append(dict(item))
    return out


def _load_extra_calendar(path: Optional[Path]) -> Tuple[Dict[str, List[Dict[str, str]]], Optional[str]]:
    """Load optional macro events calendar fail-closed.

    Missing file -> ({}, None).
    Existing unreadable, malformed JSON, or non-dict file -> ({}, 'CORRUPT_MACRO_EVENTS_CALENDAR').
    """
    if not path or not path.exists():
        return {}, None
    if not path.is_file():
        return {}, "CORRUPT_MACRO_EVENTS_CALENDAR"
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, ValueError):
        return {}, "CORRUPT_MACRO_EVENTS_CALENDAR"
    if not isinstance(raw, dict):
        return {}, "CORRUPT_MACRO_EVENTS_CALENDAR"
    out: Dict[str, List[Dict[str, str]]] = {}
    for dt_key, items in raw.items():
        if not isinstance(items, list):
            return {}, "CORRUPT_MACRO_EVENTS_CALENDAR"
        cleaned: List[Dict[str, str]] = []
        for it in items:
            if not isinstance(it, dict) or not it.get("tag"):
                return {}, "CORRUPT_MACRO_EVENTS_CALENDAR"
            cleaned.append(
                {
                    "tag": str(it["tag"]),
                    "impact": _normalize_impact(it.get("impact", "high")),
                    "source": str(it.get("source", path.name)),
                }
            )
        if cleaned:
            out[str(dt_key)] = cleaned
    return out, None


def evaluate_pre_market_regime(
    trade_date: str,
    repo_root: Path,
    overnight_gap_pct: Optional[float] = None,
    india_vix_pct: Optional[float] = None,
    fo_ban_symbols: Optional[Sequence[str]] = None,
    custom_events: Optional[Sequence[Dict[str, str]]] = None,
    extra_events_path: Optional[Path] = None,
    overnight_target_date: Optional[str] = None,
    write_output: bool = True,
) -> Dict[str, Any]:
    """Deterministically classify `trade_date` into NORMAL / CAUTION_HALF_RISK / EVENT_RISK_BLOCKED
    and evaluate forward-looking `overnight_carry_allowed` across the next-session window.
    """
    if not _is_valid_iso_date(trade_date):
        raise ValueError(f"Invalid ISO trade_date for pre-market regime: {trade_date!r}")
    overnight_scan_dates = _resolve_overnight_scan_dates(trade_date, overnight_target_date)

    reasons: List[Dict[str, str]] = []
    overnight_carry_reasons: List[Dict[str, str]] = []
    cal_path = extra_events_path or (repo_root / "config" / "macro_events_calendar.json")
    extra_cal, cal_err = _load_extra_calendar(cal_path)
    if cal_err is not None:
        err_entry = {
            "tag": cal_err,
            "impact": "high",
            "source": cal_path.name if cal_path else "macro_events_calendar",
        }
        reasons.append(dict(err_entry))
        overnight_carry_reasons.append(dict(err_entry))

    for ev in BUILTIN_HIGH_IMPACT_EVENTS.get(trade_date, []):
        reasons.append(dict(ev))
    for ev in extra_cal.get(trade_date, []):
        reasons.append(dict(ev))
    for ev in (custom_events or []):
        if isinstance(ev, dict) and ev.get("tag"):
            reasons.append(
                {
                    "tag": str(ev["tag"]),
                    "impact": _normalize_impact(ev.get("impact", "high")),
                    "source": str(ev.get("source", "custom")),
                }
            )

    # Zero-lookahead static forward calendar scan across `(trade_date, overnight_target_date]`
    # (or through the next weekday session) so NRML entries never carry overnight
    # into a scheduled Union Budget, RBI MPC, or US FOMC spillover day.
    for scan_day in overnight_scan_dates:
        for ev in list(BUILTIN_HIGH_IMPACT_EVENTS.get(scan_day, [])) + list(extra_cal.get(scan_day, [])):
            ev_tag = str(ev["tag"])
            overnight_carry_reasons.append(
                {
                    "tag": f"OVERNIGHT_NEXT_SESSION_EVENT({scan_day}):{ev_tag}",
                    "event_tag": ev_tag,
                    "event_date": scan_day,
                    "impact": _normalize_impact(ev.get("impact", "high")),
                    "source": str(ev.get("source", "macro_events_calendar")),
                }
            )

    risk_multiplier = 1.0
    vrp_short_vol_allowed = True

    has_high = any(r.get("impact") == "high" for r in reasons)
    has_medium = any(r.get("impact") == "medium" for r in reasons)
    if has_high:
        risk_multiplier = min(risk_multiplier, 0.0)
        vrp_short_vol_allowed = False
    elif has_medium:
        risk_multiplier = min(risk_multiplier, 0.5)

    if india_vix_pct is not None:
        vix_val: Optional[float]
        if isinstance(india_vix_pct, bool):
            vix_val = None
        else:
            try:
                vix_val = float(india_vix_pct)
            except (TypeError, ValueError, OverflowError):
                vix_val = None
        if vix_val is None or not math.isfinite(vix_val) or vix_val < 0.0:
            reasons.append(
                {
                    "tag": "INVALID_INDIA_VIX_INPUT",
                    "impact": "high",
                    "source": "pre_market_vix_gate",
                }
            )
            risk_multiplier = min(risk_multiplier, 0.0)
            vrp_short_vol_allowed = False
        elif vix_val > 22.0:
            reasons.append(
                {
                    "tag": f"HIGH_INDIA_VIX({vix_val:.2f}>22.0)",
                    "impact": "high",
                    "source": "pre_market_vix_gate",
                }
            )
            risk_multiplier = min(risk_multiplier, 0.0)
            vrp_short_vol_allowed = False
        elif vix_val > 19.0:
            reasons.append(
                {
                    "tag": f"ELEVATED_INDIA_VIX({vix_val:.2f}>19.0)",
                    "impact": "medium",
                    "source": "pre_market_vix_gate",
                }
            )
            risk_multiplier = min(risk_multiplier, 0.5)

    if overnight_gap_pct is not None:
        gap_val: Optional[float]
        if isinstance(overnight_gap_pct, bool):
            gap_val = None
        else:
            try:
                gap_val = float(overnight_gap_pct)
            except (TypeError, ValueError, OverflowError):
                gap_val = None
        if gap_val is None or not math.isfinite(gap_val):
            reasons.append(
                {
                    "tag": "INVALID_OVERNIGHT_GAP_INPUT",
                    "impact": "high",
                    "source": "pre_market_gap_gate",
                }
            )
            risk_multiplier = min(risk_multiplier, 0.0)
            vrp_short_vol_allowed = False
        else:
            abs_gap = abs(gap_val)
            if abs_gap > 0.75:
                reasons.append(
                    {
                        "tag": f"LARGE_OVERNIGHT_GAP({gap_val:+.2f}%)",
                        "impact": "high",
                        "source": "pre_market_gap_gate",
                    }
                )
                risk_multiplier = min(risk_multiplier, 0.0)
                vrp_short_vol_allowed = False
            elif abs_gap > 0.50:
                reasons.append(
                    {
                        "tag": f"ELEVATED_OVERNIGHT_GAP({gap_val:+.2f}%)",
                        "impact": "medium",
                        "source": "pre_market_gap_gate",
                    }
                )
                risk_multiplier = min(risk_multiplier, 0.5)

    risk_multiplier = _clamp_multiplier(risk_multiplier)
    vrp_short_vol_allowed = bool(vrp_short_vol_allowed) and (risk_multiplier > 0.0)
    regime = _classify_regime(risk_multiplier, vrp_short_vol_allowed)

    overnight_carry_mult = risk_multiplier
    overnight_carry_allowed = vrp_short_vol_allowed
    if any(r.get("impact") == "high" for r in overnight_carry_reasons):
        overnight_carry_mult = 0.0
        overnight_carry_allowed = False
    elif any(r.get("impact") == "medium" for r in overnight_carry_reasons):
        overnight_carry_mult = min(overnight_carry_mult, 0.5)
    overnight_carry_mult = _clamp_multiplier(min(overnight_carry_mult, risk_multiplier))
    overnight_carry_allowed = (
        bool(overnight_carry_allowed)
        and bool(vrp_short_vol_allowed)
        and (overnight_carry_mult > 0.0)
    )

    result: Dict[str, Any] = {
        "kind": "pre_market_regime",
        "trade_date": trade_date,
        "regime": regime,
        "risk_multiplier": risk_multiplier,
        "vrp_short_vol_allowed": vrp_short_vol_allowed,
        "overnight_carry_allowed": overnight_carry_allowed,
        "overnight_carry_risk_multiplier": overnight_carry_mult,
        "overnight_scan_dates": overnight_scan_dates,
        "overnight_carry_reasons": overnight_carry_reasons,
        "fo_ban_symbols": sorted({str(s).upper() for s in (fo_ban_symbols or []) if str(s).strip()}),
        "reasons": reasons,
        "inputs": {
            "overnight_gap_pct": overnight_gap_pct,
            "india_vix_pct": india_vix_pct,
            "overnight_target_date": overnight_target_date,
        },
        "monotonic_tighten_only": True,
        "policy_changed": False,
        "live_execution_enabled": False,
        "generated_at_ist": datetime.now(IST).isoformat(),
    }

    if write_output:
        out_path = repo_root / "data" / "runtime" / f"pre_market_regime_{trade_date}.json"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        atomic_json(out_path, result)
        result["output_path"] = str(out_path)

    return result


def _validate_saved_regime_payload(
    raw: Any,
    trade_date: str,
) -> Optional[
    Tuple[
        float,
        bool,
        float,
        bool,
        List[Dict[str, str]],
        List[Dict[str, str]],
        List[str],
        Dict[str, Any],
    ]
]:
    """Validate saved pre-market regime JSON strictly. Returns None on schema violation."""
    if not isinstance(raw, dict):
        return None
    if raw.get("trade_date") != trade_date:
        return None
    if "kind" in raw and raw.get("kind") != "pre_market_regime":
        return None
    if "risk_multiplier" not in raw or isinstance(raw["risk_multiplier"], bool):
        return None
    try:
        raw_mult_float = float(raw["risk_multiplier"])
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(raw_mult_float):
        return None
    saved_mult = _clamp_multiplier(raw_mult_float)

    if "vrp_short_vol_allowed" not in raw or not isinstance(raw["vrp_short_vol_allowed"], bool):
        return None
    saved_allowed = bool(raw["vrp_short_vol_allowed"])

    saved_regime = raw.get("regime")
    if saved_regime is not None:
        if not isinstance(saved_regime, str) or saved_regime not in VALID_REGIMES:
            return None
        if saved_regime == "EVENT_RISK_BLOCKED":
            saved_mult = 0.0
            saved_allowed = False
        elif saved_regime == "CAUTION_HALF_RISK":
            saved_mult = min(saved_mult, 0.5)

    saved_reasons: List[Dict[str, str]] = []
    if "reasons" in raw and raw["reasons"] is not None:
        if not isinstance(raw["reasons"], list):
            return None
        for item in raw["reasons"]:
            if not isinstance(item, dict) or not item.get("tag"):
                return None
            raw_imp = item.get("impact", "high")
            if not isinstance(raw_imp, str) or raw_imp.strip().lower() not in VALID_IMPACTS:
                return None
            imp = raw_imp.strip().lower()
            saved_reasons.append(
                {
                    "tag": str(item["tag"]),
                    "impact": imp,
                    "source": str(item.get("source", "saved_pre_market_regime")),
                }
            )

    # Cross-check saved_reasons against saved_mult / saved_allowed (reject contradictory saved files).
    if any(r["impact"] == "high" for r in saved_reasons):
        if saved_mult > 0.0 or saved_allowed:
            return None
    elif any(r["impact"] == "medium" for r in saved_reasons):
        if saved_mult > 0.5:
            return None

    saved_bans: List[str] = []
    if "fo_ban_symbols" in raw and raw["fo_ban_symbols"] is not None:
        if not isinstance(raw["fo_ban_symbols"], list):
            return None
        for sym in raw["fo_ban_symbols"]:
            if not isinstance(sym, str):
                return None
            if sym.strip():
                saved_bans.append(sym.strip().upper())

    raw_inputs = raw.get("inputs")
    if raw_inputs is not None and not isinstance(raw_inputs, dict):
        return None
    saved_inputs = raw_inputs if isinstance(raw_inputs, dict) else {}

    # Cross-check saved_inputs against saved_mult / saved_allowed so a tampered NORMAL file
    # carrying VIX>22 or |gap|>0.75 cannot slip through unblocked.
    saved_vix = saved_inputs.get("india_vix_pct")
    if saved_vix is not None:
        if isinstance(saved_vix, bool):
            return None
        try:
            vix_f = float(saved_vix)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(vix_f) or vix_f < 0.0 or vix_f > 22.0:
            if saved_mult > 0.0 or saved_allowed:
                return None
        elif vix_f > 19.0 and saved_mult > 0.5:
            return None

    saved_gap = saved_inputs.get("overnight_gap_pct")
    if saved_gap is not None:
        if isinstance(saved_gap, bool):
            return None
        try:
            gap_f = float(saved_gap)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(gap_f) or abs(gap_f) > 0.75:
            if saved_mult > 0.0 or saved_allowed:
                return None
        elif abs(gap_f) > 0.50 and saved_mult > 0.5:
            return None

    saved_target = saved_inputs.get("overnight_target_date")
    if saved_target is not None:
        if not isinstance(saved_target, str):
            return None
        try:
            _resolve_overnight_scan_dates(trade_date, saved_target)
        except (TypeError, ValueError):
            return None

    saved_allowed = saved_allowed and (saved_mult > 0.0)
    if saved_regime is not None and _classify_regime(saved_mult, saved_allowed) != saved_regime:
        return None

    # Validate optional forward-looking overnight carry fields (backward-compatible if absent,
    # strictly validated and fail-closed on explicit null/malformed values when present).
    saved_overnight_mult = saved_mult
    if "overnight_carry_risk_multiplier" in raw:
        raw_ov_m = raw["overnight_carry_risk_multiplier"]
        if raw_ov_m is None or isinstance(raw_ov_m, bool):
            return None
        try:
            ov_m_float = float(raw_ov_m)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(ov_m_float):
            return None
        saved_overnight_mult = min(saved_mult, _clamp_multiplier(ov_m_float))

    saved_overnight_allowed = saved_allowed and (saved_overnight_mult > 0.0)
    if "overnight_carry_allowed" in raw:
        if not isinstance(raw["overnight_carry_allowed"], bool):
            return None
        if raw["overnight_carry_allowed"] and not saved_allowed:
            return None
        saved_overnight_allowed = bool(raw["overnight_carry_allowed"]) and saved_allowed
        if not saved_overnight_allowed:
            saved_overnight_mult = 0.0
        elif saved_overnight_mult <= 0.0:
            return None

    saved_overnight_reasons: List[Dict[str, str]] = []
    if "overnight_carry_reasons" in raw and raw["overnight_carry_reasons"] is not None:
        if not isinstance(raw["overnight_carry_reasons"], list):
            return None
        for item in raw["overnight_carry_reasons"]:
            if not isinstance(item, dict) or not item.get("tag"):
                return None
            raw_imp = item.get("impact", "high")
            if not isinstance(raw_imp, str) or raw_imp.strip().lower() not in VALID_IMPACTS:
                return None
            imp = raw_imp.strip().lower()
            entry: Dict[str, str] = {
                "tag": str(item["tag"]),
                "impact": imp,
                "source": str(item.get("source", "saved_pre_market_regime")),
            }
            if item.get("event_date"):
                entry["event_date"] = str(item["event_date"])
            if item.get("event_tag"):
                entry["event_tag"] = str(item["event_tag"])
            saved_overnight_reasons.append(entry)

    if any(r["impact"] == "high" for r in saved_overnight_reasons):
        if saved_overnight_mult > 0.0 or saved_overnight_allowed:
            return None
    elif any(r["impact"] == "medium" for r in saved_overnight_reasons):
        if saved_overnight_mult > 0.5:
            return None

    return (
        saved_mult,
        saved_allowed,
        saved_overnight_mult,
        saved_overnight_allowed,
        saved_reasons,
        saved_overnight_reasons,
        saved_bans,
        saved_inputs,
    )


def load_pre_market_regime(
    repo_root: Path,
    trade_date: str,
    india_vix_pct: Optional[float] = None,
    overnight_gap_pct: Optional[float] = None,
    overnight_target_date: Optional[str] = None,
) -> Dict[str, Any]:
    """Load saved pre-market regime and combine monotonically with fresh evaluation.

    A stale saved `NORMAL` file can NEVER override fresh VIX/gap/calendar/next-session blocks,
    and a corrupt/non-finite saved file fails closed (`0.0`, `EVENT_RISK_BLOCKED`).
    """
    fresh = evaluate_pre_market_regime(
        trade_date=trade_date,
        repo_root=repo_root,
        overnight_gap_pct=overnight_gap_pct,
        india_vix_pct=india_vix_pct,
        overnight_target_date=overnight_target_date,
        write_output=False,
    )
    saved_path = repo_root / "data" / "runtime" / f"pre_market_regime_{trade_date}.json"
    if not saved_path.is_file():
        return fresh

    try:
        raw = json.loads(saved_path.read_text(encoding="utf-8"))
        parsed = _validate_saved_regime_payload(raw, trade_date)
    except (OSError, json.JSONDecodeError, ValueError, TypeError):
        parsed = None

    if parsed is None:
        fail_reason = [
            {
                "tag": "INVALID_SAVED_PRE_MARKET_REGIME",
                "impact": "high",
                "source": "saved_regime_loader",
            }
        ]
        out = dict(fresh)
        out["risk_multiplier"] = 0.0
        out["vrp_short_vol_allowed"] = False
        out["overnight_carry_allowed"] = False
        out["overnight_carry_risk_multiplier"] = 0.0
        out["regime"] = "EVENT_RISK_BLOCKED"
        out["reasons"] = _merge_reasons(fail_reason, fresh.get("reasons", []))
        out["overnight_carry_reasons"] = _merge_reasons(
            fail_reason, fresh.get("overnight_carry_reasons", [])
        )
        out["monotonic_tighten_only"] = True
        out["policy_changed"] = False
        out["live_execution_enabled"] = False
        return out

    (
        saved_mult,
        saved_allowed,
        saved_overnight_mult,
        saved_overnight_allowed,
        saved_reasons,
        saved_overnight_reasons,
        saved_bans,
        saved_inputs,
    ) = parsed
    combined_mult = _clamp_multiplier(min(saved_mult, fresh["risk_multiplier"]))
    combined_allowed = bool(saved_allowed) and bool(fresh["vrp_short_vol_allowed"]) and (combined_mult > 0.0)
    combined_regime = _classify_regime(combined_mult, combined_allowed)
    combined_reasons = _merge_reasons(saved_reasons, fresh.get("reasons", []))

    fresh_ov_mult = fresh["overnight_carry_risk_multiplier"]
    fresh_ov_allowed = bool(fresh["overnight_carry_allowed"])
    fresh_ov_reasons = list(fresh.get("overnight_carry_reasons", []))
    combined_scan_dates = list(fresh["overnight_scan_dates"])
    saved_target = saved_inputs.get("overnight_target_date")
    if overnight_target_date is None and isinstance(saved_target, str):
        fresh_saved_target = evaluate_pre_market_regime(
            trade_date=trade_date,
            repo_root=repo_root,
            overnight_gap_pct=overnight_gap_pct,
            india_vix_pct=india_vix_pct,
            overnight_target_date=saved_target,
            write_output=False,
        )
        fresh_ov_mult = min(fresh_ov_mult, fresh_saved_target["overnight_carry_risk_multiplier"])
        fresh_ov_allowed = fresh_ov_allowed and bool(fresh_saved_target["overnight_carry_allowed"])
        fresh_ov_reasons = _merge_reasons(
            fresh_ov_reasons, fresh_saved_target.get("overnight_carry_reasons", [])
        )
        combined_scan_dates = sorted(
            set(combined_scan_dates) | set(fresh_saved_target.get("overnight_scan_dates", []))
        )

    combined_overnight_mult = _clamp_multiplier(
        min(saved_overnight_mult, fresh_ov_mult, combined_mult)
    )
    combined_overnight_allowed = (
        bool(saved_overnight_allowed)
        and fresh_ov_allowed
        and combined_allowed
        and (combined_overnight_mult > 0.0)
    )
    combined_overnight_reasons = _merge_reasons(saved_overnight_reasons, fresh_ov_reasons)
    combined_bans = sorted(set(saved_bans) | set(fresh.get("fo_ban_symbols", [])))

    merged_inputs = {
        "overnight_gap_pct": (
            overnight_gap_pct if overnight_gap_pct is not None else saved_inputs.get("overnight_gap_pct")
        ),
        "india_vix_pct": (
            india_vix_pct if india_vix_pct is not None else saved_inputs.get("india_vix_pct")
        ),
        "overnight_target_date": (
            overnight_target_date
            if overnight_target_date is not None
            else saved_inputs.get("overnight_target_date")
        ),
    }

    return {
        "kind": "pre_market_regime",
        "trade_date": trade_date,
        "regime": combined_regime,
        "risk_multiplier": combined_mult,
        "vrp_short_vol_allowed": combined_allowed,
        "overnight_carry_allowed": combined_overnight_allowed,
        "overnight_carry_risk_multiplier": combined_overnight_mult,
        "overnight_scan_dates": combined_scan_dates,
        "overnight_carry_reasons": combined_overnight_reasons,
        "fo_ban_symbols": combined_bans,
        "reasons": combined_reasons,
        "inputs": merged_inputs,
        "monotonic_tighten_only": True,
        "policy_changed": False,
        "live_execution_enabled": False,
        "generated_at_ist": fresh["generated_at_ist"],
    }
