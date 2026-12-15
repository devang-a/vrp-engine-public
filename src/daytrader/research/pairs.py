"""Seal and run the bank-pair experiment through the ordinary Rust risk/OMS."""
from __future__ import annotations
import argparse
import fcntl
import json
import os
import shutil
from pathlib import Path
from daytrader.data.backfill import atomic_json
from daytrader.research.nonlinear import sha
from daytrader.research.transfer import bootstrap_days
from daytrader.research.walk_forward import fingerprint, freeze_plan, snapshot_engine
import subprocess


def run(repo,output):
    old=repo/"data/research/long-history/nominal-v3"
    new=repo/"data/research/nominal-v3"
    policy=repo/"config/policy.json"
    p=json.loads(policy.read_text())
    if p["mode"]!="paper_only" or p["live_execution_enabled"]:
        raise RuntimeError("Paper-only required")
    for root in [old,new]:
        check=json.loads((root/"nominal-validation.json").read_text())
        if check["scale_mismatches"] or check["discrepancies_over_half_percent"]:
            raise RuntimeError("Unresolved stock price-scale audit")
    engine=output/"frozen-engine"
    if not engine.exists():snapshot_engine(repo/"rust/target/release/daytrader-cli",engine)
    frozen_rust=output/"frozen-rust-core/pairs.rs"
    source=frozen_rust if frozen_rust.exists() else repo/"rust/crates/daytrader-core/src/pairs.rs"
    plan=dict(engine_sha256=sha(engine),policy_sha256=sha(policy),dataset_sha256=[fingerprint(old),fingerprint(new)],
              hypothesis_sha256=sha(output/"hypothesis.json"),qualification_sha256=sha(output/"qualification.json"),
              runner_sha256=sha(Path(__file__)),source_sha256=sha(source),
              dates="2023-2025 selection; selected active choice only reused2026Jan01-Aug24 validation and double friction",live_approval=False)
    freeze_plan(output/"sealed-plan.json",plan)
    if (output/"results.json").exists():return json.loads((output/"results.json").read_text())
    frozen_policy = output / "frozen-policy.json"
    frozen_policy.write_bytes(policy.read_bytes())
    if not (output/"frozen-src").exists():
        shutil.copytree(repo/"src/daytrader",output/"frozen-src/daytrader",ignore=shutil.ignore_patterns("__pycache__","*.pyc"))
        shutil.copytree(repo/"rust/crates/daytrader-core/src",output/"frozen-rust-core")
        (output/"frozen-rust-cli.rs").write_bytes((repo/"rust/crates/daytrader-cli/src/main.rs").read_bytes())
        (output/"frozen-Cargo.lock").write_bytes((repo/"rust/Cargo.lock").read_bytes())
    env = os.environ.copy()
    env["DAYTRADER_POLICY_PATH"] = str(frozen_policy.resolve())
    proc=subprocess.run([str(engine),"pairs-development",str(old),str(new),str(output/"selected.json")],capture_output=True,text=True,env=env)
    if proc.returncode:raise RuntimeError(f"Pair replay failed: {proc.stderr[-1000:]}")
    result=json.loads(proc.stdout)
    if result.get("policy_sha256") != plan["policy_sha256"]:
        raise RuntimeError(
            f"Native binary policy_sha256 mismatch: expected {plan['policy_sha256']}, got {result.get('policy_sha256')}"
        )
    if result["selected"] is not None:
        selected=next(c for c in result["candidates"] if c["config"]==result["selected"])
        m=result["validation"]["metrics"];s=result["stress"]["metrics"]
        uncertainty=bootstrap_days(result["validation"]["daily"])
        result["uncertainty"]=uncertainty
        passed=selected["metrics"]["net_pnl"]>0 and m["net_pnl"]>0 and s["net_pnl"]>0
        passed=passed and result["validation"]["pair_counts"]["completed_pairs"]>=30 and m["traded_days"]>=20
        passed=passed and all(x["clean"] and x["flat"] for x in [m,s]) and uncertainty["total_net_95pct_interval"][0]>0
        result["status"]="positive_development_pair_needs_new_evidence" if passed else "profitability_gate_failed"
    else:result["status"]="insufficient_completed_pair_sample"
    if [fingerprint(old),fingerprint(new)]!=plan["dataset_sha256"] or sha(engine)!=plan["engine_sha256"] or sha(policy)!=plan["policy_sha256"]:
        raise RuntimeError("Frozen pair inputs changed")
    result["sealed_plan"]=plan
    atomic_json(output/"results.json",result)
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",type=Path,default=Path("data/research/pairs-v11"))
    args=parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    with (args.output/".research.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
        r=run(Path.cwd(),args.output.resolve())
    print(json.dumps(dict(status=r["status"],selected=r["selected"],validation=r.get("validation",{}).get("metrics"),stress=r.get("stress",{}).get("metrics")),indent=2))


if __name__=="__main__":main()
