"""Read-only GCP cloud credit countdown, utilization math, and post-trial guardrail helper.

Used by:
  - Local Web Cockpit (`daytrader.cockpit.service`)
  - Automated Telegram / webhook post-close summaries (`daytrader.cli send-alert`)
  - Post-trial downsize/cleanup guard (`scripts/gcp-trial-guard.sh`)

Strictly read-only against billing & broker state: never stores credentials, tokens, or payment identifiers,
and never attempts unauthorized billing/payment mutations.
"""
from __future__ import annotations

import json
import math
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from daytrader.core.clock import IST


def _reject_nonfinite(tok: str) -> Any:
    raise ValueError(f"nonfinite_json:{tok}")


def _parse_finite_float(raw: str) -> float:
    val = float(raw)
    if not math.isfinite(val):
        raise ValueError(f"nonfinite_json:{raw}")
    return val


def _strict_float(val: Any, default: float = 0.0, *, min_val: Optional[float] = None) -> float:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return default
    out = float(val)
    if not math.isfinite(out):
        return default
    if min_val is not None and out < min_val:
        return default
    return out


def _strict_int(val: Any, default: int = 0, *, min_val: Optional[int] = None) -> int:
    if isinstance(val, bool) or not isinstance(val, int):
        return default
    if min_val is not None and val < min_val:
        return default
    return val


def _strict_str(val: Any, default: str = "", *, max_len: int = 240) -> str:
    if not isinstance(val, str):
        return default
    cleaned = val.replace("\r", " ").replace("\n", " ").strip()
    if not cleaned:
        return default
    return cleaned[:max_len]


def _parse_iso_date(raw: Any) -> Optional[date]:
    if not isinstance(raw, str) or len(raw.strip()) != 10:
        return None
    try:
        return date.fromisoformat(raw.strip())
    except ValueError:
        return None


def _format_expiry_phrase(days_left: int) -> str:
    if days_left > 0:
        return f"expires in {days_left}d"
    if days_left == 0:
        return "EXPIRED TODAY"
    return f"EXPIRED {abs(days_left)}d ago"


def load_cloud_budget_status(
    repo_root: Path,
    *,
    today_ist: Optional[Any] = None,
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """Load `config/cloud_budget.json` and compute live countdown & utilization metrics.

    Returns `(status_dict, error_code)`. Missing config returns `(None, None)`.
    """
    cfg_path = repo_root / "config" / "cloud_budget.json"
    if cfg_path.is_symlink():
        return None, "symlinked_cloud_budget_config"
    if not cfg_path.exists():
        return None, None
    if not cfg_path.is_file():
        return None, "not_a_file"
    try:
        raw = json.loads(
            cfg_path.read_text(encoding="utf-8"),
            parse_constant=_reject_nonfinite,
            parse_float=_parse_finite_float,
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError):
        return None, "invalid_cloud_budget_json"
    if not isinstance(raw, dict):
        return None, "cloud_budget_not_object"

    bg = raw.get("billing_guard")
    pvm = raw.get("primary_vm")
    rvm = raw.get("research_vm")
    if not isinstance(bg, dict) or not isinstance(pvm, dict) or not isinstance(rvm, dict):
        return None, "cloud_budget_missing_sections"

    expiry_dt = _parse_iso_date(bg.get("welcome_trial_expiry_date"))
    if expiry_dt is None:
        return None, "invalid_welcome_trial_expiry_date"

    if isinstance(today_ist, datetime):
        eff_today = today_ist.astimezone(IST).date() if today_ist.tzinfo is not None else today_ist.date()
    elif isinstance(today_ist, date):
        eff_today = today_ist
    elif isinstance(today_ist, str):
        parsed_today = _parse_iso_date(today_ist)
        if parsed_today is None:
            return None, "invalid_today_ist"
        eff_today = parsed_today
    elif today_ist is None:
        eff_today = datetime.now(IST).date()
    else:
        return None, "invalid_today_ist"

    raw_auto_charge = bg.get("auto_charge_on_trial_end")
    if raw_auto_charge is not None and not isinstance(raw_auto_charge, bool):
        return None, "invalid_auto_charge_flag"
    auto_charge = bool(raw_auto_charge) if raw_auto_charge is not None else False

    raw_methods = bg.get("payment_methods_observed")
    if raw_methods is not None and not isinstance(raw_methods, list):
        return None, "invalid_payment_methods"
    payment_methods: List[str] = [
        _strict_str(x, max_len=80)
        for x in (raw_methods or [])
        if isinstance(x, str) and x.strip()
    ][:8]

    days_left = (expiry_dt - eff_today).days
    welcome_orig = _strict_float(bg.get("welcome_trial_original_inr"), 0.0, min_val=0.0)
    welcome_rem = _strict_float(bg.get("welcome_trial_remaining_inr"), 0.0, min_val=0.0)
    dev_total = _strict_float(bg.get("developer_program_total_inr"), 0.0, min_val=0.0)
    dev_count = _strict_int(bg.get("developer_program_grants_count"), 0, min_val=0)
    dev_each = _strict_float(bg.get("developer_program_grant_each_inr"), 0.0, min_val=0.0)
    hourly_16 = _strict_float(rvm.get("est_hourly_inr_16vcpu"), 62.0, min_val=1.0)
    est_rec_cur = _strict_float(pvm.get("est_monthly_inr_current"), 690.0, min_val=0.0)
    est_rec_post = _strict_float(pvm.get("est_monthly_inr_post_trial"), 550.0, min_val=0.0)
    warn_days = _strict_int(bg.get("warn_days_before_expiry"), 14, min_val=1)
    crit_days = _strict_int(bg.get("critical_days_before_expiry"), 3, min_val=0)
    if warn_days < crit_days:
        return None, "invalid_alert_day_thresholds"

    active_welcome = welcome_rem if days_left > 0 else 0.0
    total_active = round(active_welcome + dev_total, 2)
    daily_welcome_cap = round(active_welcome / float(days_left), 2) if days_left > 0 else 0.0
    est_16vcpu_hours_total = round(active_welcome / hourly_16, 1) if days_left > 0 else 0.0
    est_16vcpu_hours_per_day = round(daily_welcome_cap / hourly_16, 2) if days_left > 0 else 0.0
    projected_recorder_spend_inr = round(est_rec_cur * (max(days_left, 0) / 30.0), 2)
    projected_unused_welcome_inr = round(max(0.0, active_welcome - projected_recorder_spend_inr), 2)
    post_trial_dev_months_covered = (
        round(dev_total / est_rec_post, 1) if est_rec_post > 0.0 else 0.0
    )

    if days_left <= crit_days:
        alert_level = "CRITICAL"
    elif days_left <= warn_days:
        alert_level = "WARNING"
    else:
        alert_level = "OK"

    # Check latest local research smoke/run report if present (read-only).
    latest_smoke: Optional[Dict[str, Any]] = None
    research_root = repo_root / "data" / "research"
    if research_root.is_dir():
        smoke_candidates = sorted(research_root.glob("gcp-smoke-*/smoke.json"))
        if smoke_candidates:
            sp = smoke_candidates[-1]
            if sp.is_file() and not sp.is_symlink():
                try:
                    sd = json.loads(
                        sp.read_text(encoding="utf-8"),
                        parse_constant=_reject_nonfinite,
                        parse_float=_parse_finite_float,
                    )
                    if isinstance(sd, dict):
                        latest_smoke = {
                            "run_dir": sp.parent.name,
                            "cpus": _strict_int(sd.get("cpus"), 0, min_val=0),
                            "rust_cargo_test_sec": _strict_int(sd.get("rust_cargo_test_sec"), 0, min_val=0),
                            "nifty_option_files": _strict_int(sd.get("nifty_option_files"), 0, min_val=0),
                            "rissin_2026_rows": _strict_int(sd.get("rissin_2026_rows"), 0, min_val=0),
                            "policy_paper_only": sd.get("policy_paper_only") is True,
                        }
                except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError):
                    latest_smoke = None

    post_type = _strict_str(pvm.get("post_trial_machine_type"), "e2-micro", max_len=40)
    expiry_phrase = _format_expiry_phrase(days_left)

    if alert_level == "CRITICAL":
        action_summary = (
            f"URGENT (Welcome Trial {expiry_phrase}; end {expiry_dt.isoformat()}): run "
            "./scripts/gcp-trial-guard.sh enforce-post-trial and verify billing autopay settings."
        )
    elif alert_level == "WARNING":
        action_summary = (
            f"Welcome Trial {expiry_phrase} ({expiry_dt.isoformat()}). Plan downsize to {post_type} "
            "(./scripts/gcp-trial-guard.sh enforce-post-trial)."
        )
    else:
        action_summary = (
            f"Healthy ({days_left}d left, Rs {active_welcome:,.0f} Welcome + Rs {dev_total:,.0f} Dev credits)."
        )

    return {
        "available": True,
        "observed_date_ist": _strict_str(raw.get("observed_date_ist"), "", max_len=32),
        "evaluated_date_ist": eff_today.isoformat(),
        "region": _strict_str(raw.get("region"), "asia-south1", max_len=32),
        "zone": _strict_str(raw.get("zone"), "asia-south1-a", max_len=32),
        "primary_vm": {
            "instance_name": _strict_str(pvm.get("instance_name"), "daytrader-recorder", max_len=64),
            "current_machine_type": _strict_str(pvm.get("current_machine_type"), "e2-medium", max_len=40),
            "post_trial_machine_type": post_type,
            "est_monthly_inr_current": est_rec_cur,
            "est_monthly_inr_post_trial": est_rec_post,
            "schedule": _strict_str(pvm.get("schedule"), "Mon-Fri 08:45-16:15 IST", max_len=64),
        },
        "research_vm": {
            "instance_name": _strict_str(rvm.get("instance_name"), "daytrader-research", max_len=64),
            "default_machine_type": _strict_str(rvm.get("default_machine_type"), "c2d-highcpu-16", max_len=40),
            "market_hours_machine_type": _strict_str(rvm.get("market_hours_machine_type"), "c2d-highcpu-8", max_len=40),
            "global_vcpu_quota": _strict_int(rvm.get("global_vcpu_quota"), 16, min_val=1),
            "est_hourly_inr_16vcpu": hourly_16,
            "max_run_hours_cap": _strict_int(rvm.get("max_run_hours_cap"), 8, min_val=1),
            "gcs_bucket": _strict_str(rvm.get("gcs_bucket"), "", max_len=120),
            "latest_smoke": latest_smoke,
        },
        "billing_guard": {
            "account_type": _strict_str(bg.get("account_type"), "free_trial_not_upgraded", max_len=64),
            "auto_charge_on_trial_end": auto_charge,
            "payment_methods_observed": payment_methods,
            "backup_payment_method": bg.get("backup_payment_method") is True,
            "manual_autopay_revoke_note": _strict_str(bg.get("manual_autopay_revoke_note"), "", max_len=360),
            "welcome_trial_original_inr": welcome_orig,
            "welcome_trial_remaining_inr": active_welcome,
            "welcome_trial_start_date": _strict_str(bg.get("welcome_trial_start_date"), "", max_len=16),
            "welcome_trial_expiry_date": expiry_dt.isoformat(),
            "days_until_trial_expiry": days_left,
            "expiry_phrase": expiry_phrase,
            "developer_program_grants_count": dev_count,
            "developer_program_grant_each_inr": dev_each,
            "developer_program_total_inr": dev_total,
            "developer_program_expiry_range": _strict_str(bg.get("developer_program_expiry_range"), "", max_len=64),
            "total_active_credits_inr": total_active,
            "monthly_safety_budget_inr": _strict_float(bg.get("monthly_safety_budget_inr"), 850.0, min_val=0.0),
            "daily_welcome_budget_inr": daily_welcome_cap,
            "est_16vcpu_hours_total": est_16vcpu_hours_total,
            "est_16vcpu_hours_per_day": est_16vcpu_hours_per_day,
            "projected_recorder_spend_inr": projected_recorder_spend_inr,
            "projected_unused_welcome_inr": projected_unused_welcome_inr,
            "post_trial_dev_months_covered": post_trial_dev_months_covered,
            "warn_days_before_expiry": warn_days,
            "critical_days_before_expiry": crit_days,
            "alert_level": alert_level,
            "action_summary": action_summary,
        },
    }, None


def summarize_cloud_budget_for_alert(
    repo_root: Path,
    *,
    today_ist: Optional[Any] = None,
) -> Dict[str, Any]:
    """Return compact sanitized fields for Telegram/webhook post-close summaries."""
    status, err = load_cloud_budget_status(repo_root, today_ist=today_ist)
    if err is not None:
        return {"cloud_budget_error": err}
    if status is None:
        return {}
    bg = status["billing_guard"]
    return {
        "gcp_trial_status": bg["expiry_phrase"],
        "gcp_trial_days_left": bg["days_until_trial_expiry"],
        "gcp_trial_expiry": bg["welcome_trial_expiry_date"],
        "gcp_credits_inr": f"Rs {bg['welcome_trial_remaining_inr']:,.0f} trial + Rs {bg['developer_program_total_inr']:,.0f} dev",
        "gcp_guard_level": bg["alert_level"],
    }
