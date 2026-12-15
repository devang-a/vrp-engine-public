"""Frozen exploratory classifier test on companies absent from training.

The dates/regimes have been examined previously. This is a new-company test,
not a new-market-date holdout, and cannot establish a no-loss trading system.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import fcntl
from pathlib import Path

from daytrader.data.backfill import atomic_json
from daytrader.research import nonlinear
from daytrader.research.walk_forward import fingerprint, freeze_plan, snapshot_engine

SOURCE_BYTES = Path(__file__).read_bytes()


def bootstrap_days(daily, samples=5000):
    import numpy as np
    values = np.array([r["metrics"]["net_pnl"] for r in daily])
    if not len(values):
        raise RuntimeError("Empty evaluation period")
    rng = np.random.default_rng(42)
    length = len(values)
    block = min(5, length)
    starts = rng.integers(0, length-block+1, size=(samples, (length+block-1)//block))
    indices = (starts[:, :, None] + np.arange(block)).reshape(samples, -1)[:, :length]
    totals = values[indices].sum(axis=1)
    return dict(method="overlapping five-session block bootstrap; exploratory after model selection",
                samples=samples, seed=42, total_net_95pct_interval=[float(x) for x in np.quantile(totals, [.025, .975])],
                limitations="Same historical regimes, conditional data coverage, and multiple research trials; not future profit probability")


def run(repo, root):
    import numpy as np
    import sklearn
    prereg = json.loads((root/"preregistered.json").read_text())
    dataset = root/"nominal-archive"
    audit = json.loads((dataset/"nominal-validation.json").read_text())
    if audit["scale_mismatches"] or audit["discrepancies_over_half_percent"] or not audit["compared_symbol_sessions"]:
        raise RuntimeError("Unresolved independent price-scale audit")
    baseline = repo/"data/research/nonlinear-v8"
    inputs = [baseline/"features.jsonl", baseline/"prehistory-features.jsonl"]
    engine = root/"frozen-engine"
    if not engine.exists():
        snapshot_engine(repo/"rust/target/release/daytrader-cli", engine)
    policy = json.loads((repo/"config/policy.json").read_text())
    if policy["live_execution_enabled"] or policy["mode"] != "paper_only":
        raise RuntimeError("Paper-only required")
    plan = dict(preregistered_sha256=nonlinear.sha(root/"preregistered.json"),
                dataset_sha256=fingerprint(dataset), baseline_features_sha256=[nonlinear.sha(p) for p in inputs],
                engine_sha256=nonlinear.sha(engine), policy_sha256=nonlinear.sha(repo/"config/policy.json"),
                learner_sha256=nonlinear.sha(nonlinear.__file__), driver_sha256=hashlib.sha256(SOURCE_BYTES).hexdigest(),
                sklearn=sklearn.__version__, numpy=np.__version__,
                stock_exclusions=audit.get("excluded_instruments", []),
                qualification="positive net and double-friction net; >=100 closes, >=50 trading days, clean/flat, positive exploratory bootstrap lower bound",
                live_approval=False, new_date_holdout=False)
    freeze_plan(root/"sealed-plan.json", plan)
    source = root/"frozen-src"/"daytrader"
    if not source.exists():
        shutil.copytree(Path(nonlinear.__file__).parents[1], source,
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    frozen_policy = root / "frozen-policy.json"
    frozen_policy.write_bytes((repo/"config/policy.json").read_bytes())
    if (root/"results.json").exists():
        return json.loads((root/"results.json").read_text())
    feature_path = root/"target-features.jsonl"
    if not feature_path.exists():
        tmp = feature_path.with_suffix(".tmp")
        meta = nonlinear.native(engine, dataset, "export-ml", tmp, "opening", policy_path=frozen_policy)
        tmp.replace(feature_path)
        meta["sha256"] = nonlinear.sha(feature_path)
        atomic_json(root/"target-features-meta.json", meta)
    if nonlinear.sha(feature_path) != json.loads((root/"target-features-meta.json").read_text())["sha256"]:
        raise RuntimeError("Target feature export changed")
    rows = []
    training_ids = set()
    for path in inputs:
        with path.open() as stream:
            for line in stream:
                row = json.loads(line)
                if row["horizon"] != prereg["horizon"] or row["x"][0] > 75/375:
                    continue
                row["skip_forecast"] = True
                training_ids.add(row["instrument_id"])
                rows.append(row)
    target_ids = set()
    with feature_path.open() as stream:
        for line in stream:
            row = json.loads(line)
            if row["horizon"] != prereg["horizon"] or row["x"][0] > 75/375:
                continue
            # Target outcomes never enter fitting, even for preceding target dates.
            row.pop("long_net_bps")
            row.pop("short_net_bps")
            row["prediction_only"] = True
            target_ids.add(row["instrument_id"])
            rows.append(row)
    if training_ids & target_ids or not target_ids <= set(prereg["target_cohort"]):
        raise RuntimeError("Target identities overlap training or differ from frozen cohort")
    scores, fits = nonlinear.fit_forecasts(rows, prereg["model"], 2024, "2026-08-24", prereg["window_sessions"])
    if any(set(f["training_instrument_ids"]) & target_ids for f in fits):
        raise RuntimeError("Target-company labels entered fitting")
    atomic_json(root/"scores.json", dict(forecasts=scores, fits=fits, training_ids=sorted(training_ids),
                                         target_ids=sorted(target_ids), target_labels_used=False))
    forecast_path = root/"forecasts.json"
    nonlinear.forecast_file(forecast_path, scores, prereg["threshold_net_bps"], "2024-09-02", "2026-08-24")
    standard = nonlinear.native(engine, dataset, "replay-forecasts", forecast_path, policy_path=frozen_policy)
    atomic_json(root/"standard.json", standard)
    stress = nonlinear.native(engine, dataset, "replay-forecasts", forecast_path, "stress", policy_path=frozen_policy)
    atomic_json(root/"stress.json", stress)
    uncertainty = bootstrap_days(standard["daily"])
    m, s = standard["metrics"], stress["metrics"]
    qualified = m["net_pnl"] > 0 and s["net_pnl"] > 0 and m["closed_trades"] >= 100 and m["traded_days"] >= 50
    qualified = qualified and uncertainty["total_net_95pct_interval"][0] > 0 and all(x["clean"] and x["flat"] for x in [m, s])
    result = dict(plan=plan, standard=m, stress=s, uncertainty=uncertainty,
                  training_identities=sorted(training_ids), target_identities=sorted(target_ids),
                  target_labels_used_for_training=False,
                  status="positive_new_company_candidate_needs_forward_evidence" if qualified else "profitability_gate_failed",
                  live_approval=False)
    if fingerprint(dataset) != plan["dataset_sha256"] or nonlinear.sha(engine) != plan["engine_sha256"] or nonlinear.sha(repo/"config/policy.json") != plan["policy_sha256"]:
        raise RuntimeError("Frozen evaluation inputs changed")
    if [nonlinear.sha(p) for p in inputs] != plan["baseline_features_sha256"]:
        raise RuntimeError("Baseline training features changed")
    atomic_json(root/"results.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("data/research/transfer-v9"))
    args = parser.parse_args()
    with (args.output/".research.lock").open("a") as run_lock, (args.output/"nominal-archive/.backfill.lock").open("a") as data_lock:
        fcntl.flock(run_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(data_lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        result = run(Path.cwd(), args.output.resolve())
    print(json.dumps({k:v for k,v in result.items() if k != "plan"}, indent=2))


if __name__ == "__main__":
    main()
