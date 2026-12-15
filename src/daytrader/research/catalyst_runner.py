"""Preregistered, provenance-sealed runner for the `catalyst-v15` study.

Strict scientific protocol:
1. Snapshot exact Rust executable, policy, and source SHA-256 before evaluation.
2. Evaluate the preregistered 8-config grid strictly on TRAIN (2022-01-03..2025-12-31)
   under both standard friction and 2x spread/impact stress.
3. Apply the sealed selection gate (closed_trades >= 100, traded_days >= 60, clean,
   flat, std net > 0, 2x stress net > 0; select highest training Net P&L) and freeze
   `selected.json` BEFORE running any 2026 or new-30-stock evaluation.
4. Compute deterministic 5-session block-bootstrap 95% confidence intervals.
5. Never touch consumed reserved dates >= 2026-08-25; never relax costs/risk/policy.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import shutil
import subprocess
from pathlib import Path
from typing import Any, Dict, List, Sequence

from daytrader.data.backfill import atomic_json


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def block_bootstrap_ci(
    daily_rows: Sequence[Dict[str, Any]],
    block_size: int = 5,
    n_boot: int = 5000,
    seed: int = 42,
) -> Dict[str, Any]:
    """Deterministic 5-session moving-block bootstrap 95% CI for total Net P&L."""
    vals = [float(d["net_pnl"]) for d in daily_rows]
    n = len(vals)
    if n < block_size:
        total = round(sum(vals), 2)
        return {"n_days": n, "block_size": block_size, "n_boot": 0, "p025": total, "p50": total, "p975": total, "prob_positive": float(total > 0)}
    rng = random.Random(seed)
    n_blocks = (n + block_size - 1) // block_size
    max_start = n - block_size
    totals: List[float] = []
    for _ in range(n_boot):
        sample: List[float] = []
        for _ in range(n_blocks):
            s = rng.randint(0, max_start)
            sample.extend(vals[s : s + block_size])
        totals.append(sum(sample[:n]))
    totals.sort()
    p025 = totals[int(0.025 * (n_boot - 1))]
    p50 = totals[int(0.50 * (n_boot - 1))]
    p975 = totals[int(0.975 * (n_boot - 1))]
    prob_pos = sum(1 for x in totals if x > 0.0) / n_boot
    return {
        "n_days": n,
        "block_size": block_size,
        "n_boot": n_boot,
        "p025": round(p025, 2),
        "p50": round(p50, 2),
        "p975": round(p975, 2),
        "prob_positive": round(prob_pos, 4),
    }


def invoke_engine(
    engine: Path,
    from_date: str,
    to_date: str,
    config_id: str,
    stress: bool,
    archives: Sequence[Path],
    policy_path: Path | None = None,
) -> Dict[str, Any]:
    cmd = [
        str(engine),
        "catalyst-v15",
        from_date,
        to_date,
        config_id,
        "stress" if stress else "std",
        *[str(a) for a in archives],
    ]
    env = os.environ.copy()
    expected_policy_sha: str | None = None
    if policy_path is not None:
        env["DAYTRADER_POLICY_PATH"] = str(policy_path.resolve())
        expected_policy_sha = sha256_file(policy_path)
    res = subprocess.run(cmd, capture_output=True, text=True, check=True, env=env)
    parsed = json.loads(res.stdout)
    if expected_policy_sha is not None and parsed.get("policy_sha256") != expected_policy_sha:
        raise RuntimeError(
            f"Native binary policy_sha256 mismatch: expected {expected_policy_sha}, got {parsed.get('policy_sha256')}"
        )
    return parsed


def summarize_run(run_obj: Dict[str, Any], stress_obj: Dict[str, Any]) -> Dict[str, Any]:
    m = run_obj["metrics"]
    ms = stress_obj["metrics"]
    cl = int(m["closed_trades"])
    wins = int(run_obj["winning_trades"])
    return {
        "config_id": run_obj["config"]["id"],
        "from_date": run_obj["from_date"],
        "to_date": run_obj["to_date"],
        "initial_capital_inr": run_obj["initial_capital"],
        "ending_equity_inr": run_obj["ending_equity"],
        "ending_equity_2x_stress_inr": stress_obj["ending_equity"],
        "closed_trades": cl,
        "winning_trades": wins,
        "win_rate_pct": round((wins / cl * 100.0) if cl else 0.0, 2),
        "fills": m["fills"],
        "days": m["days"],
        "traded_days": m["traded_days"],
        "gross_pnl_inr": m["gross_pnl"],
        "slippage_drag_inr_already_in_gross": m["slippage_drag"],
        "fees_2026_inr": m["fees"],
        "net_pnl_inr": m["net_pnl"],
        "max_drawdown_inr": m["max_drawdown"],
        "stress_2x_gross_pnl_inr": ms["gross_pnl"],
        "stress_2x_slippage_drag_inr_already_in_gross": ms["slippage_drag"],
        "stress_2x_fees_2026_inr": ms["fees"],
        "stress_2x_net_pnl_inr": ms["net_pnl"],
        "stress_2x_max_drawdown_inr": ms["max_drawdown"],
        "reconcile_clean": bool(m["clean"] and ms["clean"]),
        "books_flat": bool(m["flat"] and ms["flat"]),
        "bootstrap_95ci_std": block_bootstrap_ci(run_obj["daily"]),
        "bootstrap_95ci_stress_2x": block_bootstrap_ci(stress_obj["daily"]),
        "by_year_std": run_obj["by_year"],
        "by_year_stress_2x": stress_obj["by_year"],
    }


def select_training_winner(
    train_std: Dict[str, Any],
    train_stress: Dict[str, Any],
    min_closes: int = 100,
    min_days: int = 60,
) -> Dict[str, Any]:
    trials = []
    eligible = []
    for r_std, r_st in zip(train_std["runs"], train_stress["runs"]):
        s = summarize_run(r_std, r_st)
        ok = (
            s["closed_trades"] >= min_closes
            and s["traded_days"] >= min_days
            and s["reconcile_clean"]
            and s["books_flat"]
            and s["net_pnl_inr"] > 0.0
            and s["stress_2x_net_pnl_inr"] > 0.0
        )
        s["eligible_for_selection"] = ok
        trials.append(s)
        if ok:
            eligible.append(s)
    eligible.sort(key=lambda x: (-x["net_pnl_inr"], x["config_id"]))
    return {
        "gate": {
            "min_closed_trades": min_closes,
            "min_traded_days": min_days,
            "require_clean": True,
            "require_flat": True,
            "require_positive_std_net": True,
            "require_positive_2x_stress_net": True,
            "rank_by": "highest_training_std_net_pnl_inr",
        },
        "selected": eligible[0] if eligible else None,
        "all_trials": trials,
    }


def run_sealed_study(
    output_dir: Path,
    engine_src: Path,
    policy_src: Path,
    train_archives: Sequence[Path],
    broad_archive: Path | None,
) -> Dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    policy_doc = json.loads(policy_src.read_text(encoding="utf-8"))
    if policy_doc.get("mode") != "paper_only" or policy_doc.get("live_execution_enabled", False):
        raise ValueError("Safety violation: policy must remain paper_only with live_execution_enabled=false")
    fee_profile = str(policy_doc.get("planned_fee_profile") or "zerodha_20")
    frozen_engine = output_dir / "frozen-engine"
    frozen_policy = output_dir / "frozen-policy.json"
    if not frozen_engine.exists():
        shutil.copy2(engine_src, frozen_engine)
        frozen_engine.chmod(0o700)
    elif sha256_file(frozen_engine) != sha256_file(engine_src):
        raise RuntimeError(
            f"Existing {frozen_engine} SHA-256 differs from {engine_src}; use a fresh --output directory"
        )
    if not frozen_policy.exists():
        shutil.copy2(policy_src, frozen_policy)
    elif sha256_file(frozen_policy) != sha256_file(policy_src):
        raise RuntimeError(
            f"Existing {frozen_policy} SHA-256 differs from {policy_src}; use a fresh --output directory"
        )

    repo_root = Path(__file__).resolve().parents[3]
    catalyst_rs_path = repo_root / "rust" / "crates" / "daytrader-core" / "src" / "catalyst.rs"
    provenance = {
        "engine_sha256": sha256_file(frozen_engine),
        "policy_sha256": sha256_file(frozen_policy),
        "fee_profile": fee_profile,
        "catalyst_rs_sha256": sha256_file(catalyst_rs_path),
        "runner_py_sha256": sha256_file(Path(__file__)),
        "live_execution_enabled": False,
        "train_archives": [str(a) for a in train_archives],
        "broad_archive": str(broad_archive) if broad_archive else None,
    }
    atomic_json(output_dir / "provenance.json", provenance)

    # Stage 1: TRAIN (2022-01-03..2025-12-31) using frozen_policy explicitly
    t_std = invoke_engine(frozen_engine, "2022-01-03", "2025-12-31", "all", False, train_archives, policy_path=frozen_policy)
    t_st = invoke_engine(frozen_engine, "2022-01-03", "2025-12-31", "all", True, train_archives, policy_path=frozen_policy)
    atomic_json(output_dir / "train-std.json", t_std)
    atomic_json(output_dir / "train-stress.json", t_st)

    selection = select_training_winner(t_std, t_st)
    atomic_json(output_dir / "selected.json", selection)

    evaluations: Dict[str, Any] = {}
    winner = selection["selected"]
    if winner is not None:
        cid = winner["config_id"]
        # Eval 1: Temporal OOS 2026-01-01..2026-08-24 on existing cohorts
        e1_std = invoke_engine(frozen_engine, "2026-01-01", "2026-08-24", cid, False, train_archives, policy_path=frozen_policy)
        e1_st = invoke_engine(frozen_engine, "2026-01-01", "2026-08-24", cid, True, train_archives, policy_path=frozen_policy)
        atomic_json(output_dir / "eval-existing-2026-std.json", e1_std)
        atomic_json(output_dir / "eval-existing-2026-stress.json", e1_st)
        evaluations["existing_cohorts_2026_oos"] = summarize_run(e1_std["runs"][0], e1_st["runs"][0])

        if broad_archive and broad_archive.exists():
            # Eval 2a: Brand-new 30-stock broad universe FULL 2-year (2024-08-12..2026-08-24)
            e2_std = invoke_engine(frozen_engine, "2024-08-12", "2026-08-24", cid, False, [broad_archive], policy_path=frozen_policy)
            e2_st = invoke_engine(frozen_engine, "2024-08-12", "2026-08-24", cid, True, [broad_archive], policy_path=frozen_policy)
            atomic_json(output_dir / "eval-broad30-full-std.json", e2_std)
            atomic_json(output_dir / "eval-broad30-full-stress.json", e2_st)
            evaluations["brand_new_30stocks_2024_2026"] = summarize_run(e2_std["runs"][0], e2_st["runs"][0])

            # Eval 2b: Brand-new 30-stock broad universe 2026-ONLY (NEW COMPANIES + NEW DATES!)
            e2b_std = invoke_engine(frozen_engine, "2026-01-01", "2026-08-24", cid, False, [broad_archive], policy_path=frozen_policy)
            e2b_st = invoke_engine(frozen_engine, "2026-01-01", "2026-08-24", cid, True, [broad_archive], policy_path=frozen_policy)
            atomic_json(output_dir / "eval-broad30-2026-std.json", e2b_std)
            atomic_json(output_dir / "eval-broad30-2026-stress.json", e2b_st)
            evaluations["brand_new_30stocks_2026_double_oos"] = summarize_run(e2b_std["runs"][0], e2b_st["runs"][0])

            # Eval 3: Combined ~50-stock single ₹25k portfolio on 2026-01-01..2026-08-24
            all_arch = list(train_archives) + [broad_archive]
            e3_std = invoke_engine(frozen_engine, "2026-01-01", "2026-08-24", cid, False, all_arch, policy_path=frozen_policy)
            e3_st = invoke_engine(frozen_engine, "2026-01-01", "2026-08-24", cid, True, all_arch, policy_path=frozen_policy)
            atomic_json(output_dir / "eval-combined50-2026-std.json", e3_std)
            atomic_json(output_dir / "eval-combined50-2026-stress.json", e3_st)
            evaluations["combined_50stocks_2026_oos"] = summarize_run(e3_std["runs"][0], e3_st["runs"][0])

    if sha256_file(frozen_policy) != provenance["policy_sha256"]:
        raise RuntimeError("Frozen policy changed during evaluation; result not published")

    results = {
        "kind": "catalyst_v15_sealed_results",
        "provenance": provenance,
        "training_selection": selection,
        "evaluations": evaluations,
        "notes": [
            "Gross P&L is computed at simulated fill prices and already includes slippage drag; never subtract slippage twice.",
            f"Net P&L = Gross P&L - 2026 MIS Statutory/Brokerage Fees (fee_profile={fee_profile}).",
            "All runs use conservative next-bar-close fills, 1-bar entry TTL, SEBI <=8 OPS, 15:10 cutoff, 15:12 hard flatten, continuous ₹25,000 paper equity.",
            "Reserved 2026-08-25..2026-11-20 dates are strictly excluded.",
            "Historical MIS short-availability / broker RMS short-blocks and exact tick spreads require forward live-paper verification.",
        ],
    }
    atomic_json(output_dir / "results.json", results)
    return results


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--output", type=Path, default=Path("data/research/catalyst-v15/run"))
    p.add_argument("--engine", type=Path, default=Path("rust/target/release/daytrader-cli"))
    p.add_argument("--policy", type=Path, default=Path("config/policy.json"))
    p.add_argument("--broad-archive", type=Path, default=None)
    args = p.parse_args()
    train_archives = [
        Path("data/research/long-history/nominal-v3"),
        Path("data/research/nominal-v3"),
        Path("data/research/transfer-v9/nominal-archive"),
    ]
    res = run_sealed_study(args.output, args.engine, args.policy, train_archives, args.broad_archive)
    print(json.dumps({"selected": res["training_selection"]["selected"], "evaluations": res["evaluations"]}, indent=2))


if __name__ == "__main__":
    main()
