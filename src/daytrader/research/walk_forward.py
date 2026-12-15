"""Freeze experiment inputs before the native chronological evaluation."""
from __future__ import annotations
import hashlib
import fcntl
import json
import os
import subprocess
from pathlib import Path
from daytrader.data.config import load_policy
from daytrader.data.backfill import atomic_json


def fingerprint(archive: Path) -> str:
    digest = hashlib.sha256()
    paths = [archive / "cohort.json"] + sorted(archive.glob("date=*/bars_1m*.jsonl.gz"))
    paths += [archive / name for name in ["nominal-manifest.json", "transport-aliases.json", "nominal-validation.json"]
              if (archive / name).exists()]
    for path in paths:
        digest.update(str(path.relative_to(archive)).encode())
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def freeze_plan(path: Path, plan: dict) -> None:
    if path.exists():
        if json.loads(path.read_text()) != plan:
            raise RuntimeError("Sealed experiment inputs changed. Do not reuse its holdout for tuning; choose fresh unseen dates and document prior experiments.")
    else:
        atomic_json(path, plan)


def snapshot_engine(binary: Path, destination: Path) -> str:
    """Hash the exact bytes executed, immune to a concurrent Cargo rebuild."""
    data = binary.read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    if destination.exists():
        if hashlib.sha256(destination.read_bytes()).hexdigest() != digest:
            raise RuntimeError("Frozen engine differs from current build; preserve the run and use fresh evaluation dates for new experiments")
    else:
        tmp = destination.with_suffix(".tmp")
        tmp.write_bytes(data)
        tmp.chmod(0o700)
        tmp.replace(destination)
    return digest


def run_walk_forward(repo: Path, archive: Path, output: Path,
                     train: int = 120, test: int = 20, holdout: int = 60):
    output.mkdir(parents=True, exist_ok=True)
    with (archive / ".backfill.lock").open("a") as data_lock, (output / ".research.lock").open("a") as run_lock:
        fcntl.flock(data_lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        fcntl.flock(run_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return _run_locked(repo, archive, output, train, test, holdout)


def _run_locked(repo, archive, output, train, test, holdout):
    policy_path = repo / "config/policy.json"
    if load_policy(policy_path).get("mode") != "paper_only":
        raise RuntimeError("paper_only policy required")
    summary_path = archive / "backfill-summary.json"
    summary = json.loads(summary_path.read_text())
    if summary["failed_chunks"] or summary["empty_chunks"]:
        raise RuntimeError("Resolve failed/empty download chunks before sealing research")
    binary = repo / "rust/target/release/daytrader-cli"
    if not binary.exists():
        raise RuntimeError("Build first: cd rust && cargo build --release -p daytrader-cli")
    output.mkdir(parents=True, exist_ok=True)
    engine = output / "frozen-engine"
    frozen_policy = output / "frozen-policy.json"
    if (output / "sealed-plan.json").exists():
        previous = json.loads((output / "sealed-plan.json").read_text())
        if not engine.exists():
            raise RuntimeError("Sealed run has no frozen executable; preserve it as an unaudited earlier experiment")
        digest = hashlib.sha256(engine.read_bytes()).hexdigest()
        if digest != previous["engine_sha256"]:
            raise RuntimeError("Frozen executable fingerprint mismatch")
        policy_for_run = frozen_policy if frozen_policy.exists() else policy_path
    else:
        digest = snapshot_engine(binary, engine)
        frozen_policy.write_bytes(policy_path.read_bytes())
        policy_for_run = frozen_policy
    policy_digest = hashlib.sha256(policy_for_run.read_bytes()).hexdigest()
    plan = {"schema_version": 2, "dataset_sha256": fingerprint(archive),
        "engine_sha256": digest,
        "policy_sha256": policy_digest,
        "train_sessions": train, "test_sessions": test, "holdout_sessions": holdout,
        "selection": "highest_training_net_PnL_with_20_fills_and_clean_flat_books_or_cash",
        "capital": "daily_reset_no_compounding", "simulator": "next_observed_close_protected_limit",
        "candidate_grid": "fixed_control_plus_8_ATR_ORB_configs_plus_cash_v1"}
    freeze_plan(output / "sealed-plan.json", plan)
    path = output / "results.json"
    if path.exists():
        return json.loads(path.read_text())
    env = os.environ.copy()
    env["DAYTRADER_POLICY_PATH"] = str(policy_for_run.resolve())
    proc = subprocess.run([str(engine), "walk-forward", str(archive), str(train), str(test), str(holdout)],
        capture_output=True, text=True, env=env)
    if proc.returncode:
        # Native research errors contain only local data diagnostics; no provider is called.
        raise RuntimeError(f"Native research failed: {proc.stderr[-1000:]}")
    report = json.loads(proc.stdout)
    if report.get("policy_sha256") != policy_digest:
        raise RuntimeError(
            f"Native binary policy_sha256 mismatch: expected {policy_digest}, got {report.get('policy_sha256')}"
        )
    if (
        hashlib.sha256(engine.read_bytes()).hexdigest() != digest
        or hashlib.sha256(policy_for_run.read_bytes()).hexdigest() != policy_digest
        or fingerprint(archive) != plan["dataset_sha256"]
    ):
        raise RuntimeError("Frozen inputs changed during evaluation; result not published")
    report["sealed_plan"] = plan
    atomic_json(path, report)
    write_chart(output / "results.html", report)
    return report


def write_chart(path: Path, report: dict):
    # Self-contained chart: no server, network requests or external libraries.
    payload = json.dumps(report["daily_oos"]).replace("<", "\\u003c")
    wf, hold = report["walk_forward"], report["holdout"]
    html = '''<!doctype html><html><head><meta charset="utf-8"><style>
body{color:var(--foreground,#ddd);font-family:var(--font-sans,system-ui);margin:0}
svg{width:100%;height:300px;overflow:visible} .details{font-size:13px;color:var(--muted-foreground,#999)}
.cards{display:flex;gap:12px;flex-wrap:wrap}.card{background:var(--card,#171c27);border:1px solid var(--border,#333);border-radius:var(--radius,8px);padding:16px;flex:1;min-width:160px}
strong{font-size:22px} text{font-size:11px;fill:var(--muted-foreground,#999)}
</style></head><body><div class="cards"><div class="card">Walk-forward net<br><strong id="wf"></strong></div><div class="card">Sealed holdout net<br><strong id="hold"></strong></div></div>
<p class="details">Cumulative simulated net P&amp;L · fixed daily ₹25,000 budget · not compounded returns. Gray line: cash. Blue: walk-forward; orange: frozen holdout.</p>
<svg id="chart" viewBox="0 0 700 300" role="img" aria-label="Cumulative out-of-sample net P and L"></svg><div id="hover" class="details">Move across the chart to inspect a session.</div>
<p class="details">Fees and slippage are included in net P&amp;L. Reported gross already includes fill slippage. No profitable-strategy claim is made by this chart.</p><script>
const rows=DATA;const svg=document.getElementById('chart'),ns='http://www.w3.org/2000/svg';
const money=x=>new Intl.NumberFormat('en-IN',{style:'currency',currency:'INR',maximumFractionDigits:2}).format(x);
document.getElementById('wf').textContent=money(WF);document.getElementById('hold').textContent=money(HOLD);
let acc=0;const values=rows.map(r=>acc+=r.metrics.net_pnl),low=values.every(v=>v===0)?-100:Math.min(0,...values),high=values.every(v=>v===0)?100:Math.max(0,...values),span=Math.max(high-low,1);
const x=i=>60+i/(Math.max(rows.length-1,1))*620,y=v=>260-(v-low)/span*230;
const add=(tag,attrs)=>{let e=document.createElementNS(ns,tag);for(let[k,v]of Object.entries(attrs))e.setAttribute(k,v);svg.appendChild(e);return e};
for(let i=0;i<=4;i++){let v=low+span*i/4;add('line',{x1:60,y1:y(v),x2:680,y2:y(v),stroke:'var(--border,#333)'});add('text',{x:0,y:y(v)+4}).textContent=Math.round(v).toLocaleString('en-IN')}
add('line',{x1:60,y1:y(0),x2:680,y2:y(0),stroke:'var(--muted-foreground,#888)','stroke-dasharray':'5 4'});
for(const[phase,color]of [['walk_forward','var(--chart-1,#66aaff)'],['sealed_holdout','var(--chart-2,#ffb454)']]){const points=rows.map((r,i)=>r.phase===phase?`${x(i)},${y(values[i])}`:null).filter(Boolean).join(' ');add('polyline',{points,fill:'none',stroke:color,'stroke-width':2})}
const split=rows.findIndex(r=>r.phase==='sealed_holdout');if(split>=0){add('line',{x1:x(split),y1:20,x2:x(split),y2:260,stroke:'var(--muted-foreground,#888)','stroke-dasharray':'3 4'})}
for(let i of [0,rows.length-1])add('text',{x:x(i),y:288,'text-anchor':i?'end':'start'}).textContent=rows[i].date;
const marker=add('circle',{cx:0,cy:0,r:4,fill:'var(--foreground,#ddd)',visibility:'hidden'});
svg.addEventListener('pointermove',e=>{const rect=svg.getBoundingClientRect(),px=(e.clientX-rect.left)/rect.width*700;const i=Math.max(0,Math.min(rows.length-1,Math.round((px-60)/620*(rows.length-1))));marker.setAttribute('cx',x(i));marker.setAttribute('cy',y(values[i]));marker.setAttribute('visibility','visible');document.getElementById('hover').textContent=`${rows[i].date} · ${rows[i].candidate} · day ${money(rows[i].metrics.net_pnl)} · cumulative ${money(values[i])}`});
</script></body></html>'''
    diagnostics = [d for d in report["development_diagnostics"] if d["candidate"]["id"] != "cash"]
    maximum = max(abs(d["development_only"]["net_pnl"]) for d in diagnostics) or 1
    marks = []
    for i, d in enumerate(diagnostics):
        c, m = d["candidate"], d["development_only"]
        label = "Fixed stop control" if c["atr_multiple"] == 0 else f'ATR {c["atr_multiple"]} / R {c["target_r"]}' + (" / index" if c["index_aligned"] else "")
        width = abs(m["net_pnl"]) / maximum * 320
        y = 18 + i * 30
        marks.append(f'<text x="0" y="{y+14}">{label}</text><rect x="{500-width:.2f}" y="{y}" width="{width:.2f}" height="20" fill="var(--chart-1,#66aaff)"><title>{label}: net INR {m["net_pnl"]:,.2f}; flat every day: {m["flat"]}</title></rect><text x="520" y="{y+14}">₹{m["net_pnl"]:,.0f}</text>')
    dev_days = diagnostics[0]["development_only"]["days"]
    comparison = f'<p class="details">Development-period net P&amp;L by rule · {dev_days} sessions · NOT out-of-sample results</p><svg viewBox="0 0 700 300" role="img" aria-label="Trading rule development net P and L">' + ''.join(marks) + '<line x1="500" y1="10" x2="500" y2="292" stroke="var(--border,#333)"/><text x="500" y="299" text-anchor="middle">₹0</text></svg>'
    html = html.replace('<div class="cards">', comparison+'<div class="cards">', 1)
    html = html.replace('const rows=DATA;', 'const rows='+payload+';').replace('money(WF)',f'money({wf["net_pnl"]})').replace('money(HOLD)',f'money({hold["net_pnl"]})')
    path.write_text(html, encoding="utf-8")
